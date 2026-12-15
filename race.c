#define _POSIX_C_SOURCE 200809L

#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_CARS 32
#define MAX_LANES 8
#define MAX_CELLS 128
#define MAX_PATH 128
#define MAX_OBSERVERS 64
#define MAX_MESSAGE 4096
#define DRIVER_RETRIES 5
#define DRIVER_TIMEOUT_MS 1200
#define OBSERVER_TIMEOUT_MS 10000

/* The judge owns race state; drivers receive snapshots and submit routes. */
typedef struct {
    int id;
    int team;
    int lane;
    int position;
    int start_offset;
    int progress;
    int last_move;
    int finish_order;
    bool connected;
    bool finished;
    bool retired;
    bool retire_after_round;
    struct sockaddr_in address;
} Car;

typedef struct {
    bool used;
    struct sockaddr_in address;
    int64_t last_seen;
} Observer;

typedef struct {
    int teams;
    int cars_per_team;
    int lanes;
    int cells;
    int laps;
    int max_rounds;
    int delay_ms;
    int startup_timeout;
    unsigned int seed;
    bool random_start;
    bool retired_after_active;
    bool team_rank_by_best_car;
} Config;

typedef struct {
    int lane;
    int position;
} Cell;

typedef struct {
    struct sockaddr_in address;
    bool acknowledged;
} ShutdownRecipient;

static volatile sig_atomic_t running = 1;

static void handle_signal(int signal_number)
{
    (void)signal_number;
    running = 0;
}

static int64_t monotonic_ms(void)
{
    struct timespec now;
    if (clock_gettime(CLOCK_MONOTONIC, &now) != 0) {
        return 0;
    }
    return (int64_t)now.tv_sec * 1000 + now.tv_nsec / 1000000;
}

static int parse_int(const char *text, int minimum, int maximum, int *result)
{
    char *end = NULL;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' ||
        value < minimum || value > maximum) {
        return -1;
    }
    *result = (int)value;
    return 0;
}

static int parse_seed(const char *text, unsigned int *result)
{
    char *end = NULL;
    errno = 0;
    unsigned long value = strtoul(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value > UINT32_MAX) {
        return -1;
    }
    *result = (unsigned int)value;
    return 0;
}

static int resolve_ipv4(const char *host, const char *port, bool passive,
                        struct sockaddr_in *address)
{
    struct addrinfo hints;
    struct addrinfo *results = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = passive ? AI_PASSIVE : 0;

    int error = getaddrinfo((strcmp(host, "*") == 0) ? NULL : host,
                            port, &hints, &results);
    if (error != 0) {
        fprintf(stderr, "Не удалось определить адрес %s:%s: %s\n",
                host, port, gai_strerror(error));
        return -1;
    }

    memcpy(address, results->ai_addr, sizeof(*address));
    freeaddrinfo(results);
    return 0;
}

static int make_udp_socket(void)
{
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) {
        perror("socket");
    }
    return fd;
}

static bool same_address(const struct sockaddr_in *left,
                         const struct sockaddr_in *right)
{
    return left->sin_family == right->sin_family &&
           left->sin_port == right->sin_port &&
           left->sin_addr.s_addr == right->sin_addr.s_addr;
}

static int send_message(int fd, const struct sockaddr_in *address,
                        const char *message)
{
    size_t length = strlen(message);
    ssize_t sent = sendto(fd, message, length, 0,
                          (const struct sockaddr *)address,
                          sizeof(*address));
    if (sent < 0 || (size_t)sent != length) {
        return -1;
    }
    return 0;
}

static void print_usage(const char *program)
{
    fprintf(stderr,
            "Использование:\n"
            "  %s server <bind-ip|*> <port> [параметры]\n"
            "  %s driver <server-ip> <port> <car-id> [--strategy fast|random] "
            "[--seed N]\n"
            "  %s observer <server-ip> <port>\n"
            "Параметры сервера: --teams N --cars-per-team N --lanes N "
            "--cells N --laps N --max-rounds N --delay-ms N "
            "--startup-timeout SEC --seed N --start-order random|id "
            "--retired-order progress|after-active "
            "--team-ranking places|best-car\n",
            program, program, program);
}

static int parse_server_args(int argc, char **argv, Config *config,
                             struct sockaddr_in *bind_address)
{
    config->teams = 2;
    config->cars_per_team = 2;
    config->lanes = 2;
    config->cells = 24;
    config->laps = 3;
    config->max_rounds = 500;
    config->delay_ms = 0;
    config->startup_timeout = 60;
    config->seed = (unsigned int)time(NULL);
    config->random_start = true;
    config->retired_after_active = true;
    config->team_rank_by_best_car = false;

    if (argc < 4 || resolve_ipv4(argv[2], argv[3], true, bind_address) != 0) {
        return -1;
    }

    for (int i = 4; i < argc; i += 2) {
        if (i + 1 >= argc) {
            return -1;
        }
        const char *name = argv[i];
        const char *value = argv[i + 1];
        if (strcmp(name, "--teams") == 0) {
            if (parse_int(value, 1, MAX_CARS / 2, &config->teams) != 0) return -1;
        } else if (strcmp(name, "--cars-per-team") == 0) {
            if (parse_int(value, 1, 2, &config->cars_per_team) != 0) return -1;
        } else if (strcmp(name, "--lanes") == 0) {
            if (parse_int(value, 2, MAX_LANES, &config->lanes) != 0) return -1;
        } else if (strcmp(name, "--cells") == 0) {
            if (parse_int(value, 4, MAX_CELLS, &config->cells) != 0) return -1;
        } else if (strcmp(name, "--laps") == 0) {
            if (parse_int(value, 1, 100, &config->laps) != 0) return -1;
        } else if (strcmp(name, "--max-rounds") == 0) {
            if (parse_int(value, 1, 100000, &config->max_rounds) != 0) return -1;
        } else if (strcmp(name, "--delay-ms") == 0) {
            if (parse_int(value, 0, 5000, &config->delay_ms) != 0) return -1;
        } else if (strcmp(name, "--startup-timeout") == 0) {
            if (parse_int(value, 0, 3600, &config->startup_timeout) != 0) return -1;
        } else if (strcmp(name, "--seed") == 0) {
            if (parse_seed(value, &config->seed) != 0) return -1;
        } else if (strcmp(name, "--start-order") == 0) {
            if (strcmp(value, "random") == 0) {
                config->random_start = true;
            } else if (strcmp(value, "id") == 0) {
                config->random_start = false;
            } else {
                return -1;
            }
        } else if (strcmp(name, "--retired-order") == 0) {
            if (strcmp(value, "after-active") == 0) {
                config->retired_after_active = true;
            } else if (strcmp(value, "progress") == 0) {
                config->retired_after_active = false;
            } else {
                return -1;
            }
        } else if (strcmp(name, "--team-ranking") == 0) {
            if (strcmp(value, "places") == 0) {
                config->team_rank_by_best_car = false;
            } else if (strcmp(value, "best-car") == 0) {
                config->team_rank_by_best_car = true;
            } else {
                return -1;
            }
        } else {
            return -1;
        }
    }

    int car_count = config->teams * config->cars_per_team;
    if (car_count > MAX_CARS || config->cells < car_count) {
        fprintf(stderr, "Число клеток трассы должно быть не меньше числа машин.\n");
        return -1;
    }
    return 0;
}

static const char *car_state(const Car *car)
{
    if (car->finished) return "финишировал";
    if (car->retired) return "сошел";
    return "на трассе";
}

static void emit(Observer observers[], int fd, const char *format, ...)
{
    char body[MAX_MESSAGE - 8];
    char packet[MAX_MESSAGE];
    va_list arguments;
    va_start(arguments, format);
    vsnprintf(body, sizeof(body), format, arguments);
    va_end(arguments);

    printf("%s\n", body);
    fflush(stdout);
    snprintf(packet, sizeof(packet), "EV %s", body);
    int64_t now = monotonic_ms();
    for (int i = 0; i < MAX_OBSERVERS; ++i) {
        if (!observers[i].used) continue;
        if (now - observers[i].last_seen > OBSERVER_TIMEOUT_MS) {
            observers[i].used = false;
            continue;
        }
        (void)send_message(fd, &observers[i].address, packet);
    }
}

static void send_snapshot(Observer observers[], int fd, const Config *config,
                          const Car cars[], int car_count, int round_number)
{
    char summary[MAX_MESSAGE - 8];
    snprintf(summary, sizeof(summary),
             "СНИМОК: раунд %d; клеточная кольцевая трасса "
             "(%d дорожек, %d клеток, %d кругов).",
             round_number, config->lanes, config->cells, config->laps);
    emit(observers, fd, "%s", summary);
    for (int i = 0; i < car_count; ++i) {
        char packet[MAX_MESSAGE];
        snprintf(packet, sizeof(packet),
                 "EV Машина %d (команда %d): %s, дорожка %d, клетка %d, "
                 "прогресс %d.",
                 cars[i].id, cars[i].team + 1, car_state(&cars[i]),
                 cars[i].lane, cars[i].position, cars[i].progress);
        for (int j = 0; j < MAX_OBSERVERS; ++j) {
            if (observers[j].used) {
                (void)send_message(fd, &observers[j].address, packet);
            }
        }
    }
}

static void draw_track(Observer observers[], int fd, const Config *config,
                       const Car cars[], int car_count)
{
    char board[MAX_MESSAGE - 8];
    size_t used = 0;
    for (int lane = 0; lane < config->lanes; ++lane) {
        int written = snprintf(board + used, sizeof(board) - used,
                               "дорожка %d: ", lane == 0 ? 1 : lane + 1);
        if (written < 0 || (size_t)written >= sizeof(board) - used) break;
        used += (size_t)written;
        for (int position = 0; position < config->cells; ++position) {
            char symbol = '.';
            for (int c = 0; c < car_count; ++c) {
                if (!cars[c].finished && !cars[c].retired &&
                    cars[c].lane == lane && cars[c].position == position) {
                    symbol = cars[c].id < 26
                                 ? (char)('A' + cars[c].id)
                                 : (char)('a' + cars[c].id - 26);
                    break;
                }
            }
            if (used + 2 >= sizeof(board)) break;
            board[used++] = symbol;
        }
        board[used] = '\0';
        if (used + 2 < sizeof(board)) {
            board[used++] = '\n';
            board[used] = '\0';
        }
    }
    emit(observers, fd, "СОСТОЯНИЕ ТРАССЫ:\n%s", board);
}

static void send_observer_ready(int fd, const struct sockaddr_in *address)
{
    (void)send_message(fd, address, "OBS READY");
}

static int observer_index(Observer observers[],
                          const struct sockaddr_in *address)
{
    for (int i = 0; i < MAX_OBSERVERS; ++i) {
        if (observers[i].used && same_address(&observers[i].address, address)) {
            return i;
        }
    }
    return -1;
}

static int add_observer(Observer observers[],
                        const struct sockaddr_in *address)
{
    int index = observer_index(observers, address);
    if (index >= 0) {
        observers[index].last_seen = monotonic_ms();
        return index;
    }
    for (int i = 0; i < MAX_OBSERVERS; ++i) {
        if (!observers[i].used) {
            observers[i].used = true;
            observers[i].address = *address;
            observers[i].last_seen = monotonic_ms();
            return i;
        }
    }
    return -1;
}

static void handle_observer_message(const char *message,
                                    const struct sockaddr_in *source,
                                    Observer observers[], int fd,
                                    const Config *config, const Car cars[],
                                    int car_count, int round_number)
{
    if (strcmp(message, "OBS JOIN") == 0) {
        int index = add_observer(observers, source);
        if (index < 0) {
            (void)send_message(fd, source, "OBS FULL");
            return;
        }
        send_observer_ready(fd, source);
        send_snapshot(observers, fd, config, cars, car_count, round_number);
    } else if (strcmp(message, "OBS PING") == 0) {
        int index = observer_index(observers, source);
        if (index >= 0) observers[index].last_seen = monotonic_ms();
    } else if (strcmp(message, "OBS LEAVE") == 0) {
        int index = observer_index(observers, source);
        if (index >= 0) observers[index].used = false;
        (void)send_message(fd, source, "OBS BYE");
    }
}

static void handle_hello(const char *message, const struct sockaddr_in *source,
                         Car cars[], int car_count, int fd)
{
    int id = -1;
    char strategy[16];
    if (sscanf(message, "HELLO %d %15s", &id, strategy) != 2 ||
        id < 0 || id >= car_count ||
        (strcmp(strategy, "fast") != 0 && strcmp(strategy, "random") != 0)) {
        (void)send_message(fd, source, "ERROR invalid-driver");
        return;
    }
    if (cars[id].connected && !same_address(&cars[id].address, source)) {
        (void)send_message(fd, source, "ERROR car-id-already-connected");
        return;
    }
    cars[id].connected = true;
    cars[id].address = *source;
    char response[64];
    snprintf(response, sizeof(response), "WELCOME %d", id);
    (void)send_message(fd, source, response);
}

static void handle_control_message(const char *message,
                                  const struct sockaddr_in *source,
                                  Observer observers[], int fd,
                                  const Config *config, Car cars[],
                                  int car_count, int round_number)
{
    if (strncmp(message, "OBS ", 4) == 0) {
        handle_observer_message(message, source, observers, fd, config, cars,
                                 car_count, round_number);
    } else if (strncmp(message, "HELLO ", 6) == 0) {
        handle_hello(message, source, cars, car_count, fd);
    }
}

static int registered_cars(const Car cars[], int car_count)
{
    int registered = 0;
    for (int i = 0; i < car_count; ++i) {
        if (cars[i].connected) ++registered;
    }
    return registered;
}

static int active_cars(const Car cars[], int car_count)
{
    int active = 0;
    for (int i = 0; i < car_count; ++i) {
        if (!cars[i].finished && !cars[i].retired) ++active;
    }
    return active;
}

static int modulo(int value, int divisor)
{
    int result = value % divisor;
    return result < 0 ? result + divisor : result;
}

static bool car_precedes(const Car *left, const Car *right)
{
    if (left->progress != right->progress) {
        return left->progress > right->progress;
    }
    if (left->lane != right->lane) {
        return left->lane < right->lane;
    }
    if (left->start_offset != right->start_offset) {
        return left->start_offset < right->start_offset;
    }
    return left->id < right->id;
}

static int build_round_order(const Car cars[], int car_count, int order[])
{
    int count = 0;
    for (int i = 0; i < car_count; ++i) {
        if (cars[i].finished || cars[i].retired) continue;
        int insertion = count;
        while (insertion > 0 &&
               car_precedes(&cars[i], &cars[order[insertion - 1]])) {
            order[insertion] = order[insertion - 1];
            --insertion;
        }
        order[insertion] = i;
        ++count;
    }
    return count;
}

static void format_order(const int order[], int count, const Car cars[],
                         char *buffer, size_t buffer_size)
{
    size_t used = 0;
    for (int i = 0; i < count && used < buffer_size; ++i) {
        int written = snprintf(buffer + used, buffer_size - used,
                               "%s%d", i == 0 ? "" : ", ", cars[order[i]].id);
        if (written < 0 || (size_t)written >= buffer_size - used) break;
        used += (size_t)written;
    }
}

static void encode_occupancy(const Config *config, const Car cars[],
                             int car_count, char *buffer)
{
    size_t offset = 0;
    for (int lane = 0; lane < config->lanes; ++lane) {
        for (int position = 0; position < config->cells; ++position) {
            bool occupied = false;
            for (int i = 0; i < car_count; ++i) {
                if (!cars[i].finished && !cars[i].retired &&
                    cars[i].lane == lane && cars[i].position == position) {
                    occupied = true;
                    break;
                }
            }
            buffer[offset++] = occupied ? '1' : '0';
        }
    }
    buffer[offset] = '\0';
}

static int parse_reply(const char *message, int expected_round, int car_id,
                       Cell path[], int *path_length)
{
    int round = -1;
    int id = -1;
    int count = -1;
    int offset = 0;
    if (sscanf(message, "REPLY %d %d %d %n", &round, &id, &count, &offset) != 3 ||
        round != expected_round || id != car_id || count < 0 ||
        count > MAX_PATH) {
        return -1;
    }
    const char *cursor = message + offset;
    for (int i = 0; i < count; ++i) {
        char *end = NULL;
        long lane = strtol(cursor, &end, 10);
        if (end == cursor || *end != ',' || lane < 0 || lane >= MAX_LANES) {
            return -1;
        }
        cursor = end + 1;
        long position = strtol(cursor, &end, 10);
        if (end == cursor || position < 0 || position >= MAX_CELLS) {
            return -1;
        }
        path[i].lane = (int)lane;
        path[i].position = (int)position;
        cursor = end;
        if (*cursor == ' ') ++cursor;
        else if (i + 1 < count) return -1;
    }
    while (*cursor == ' ') ++cursor;
    if (*cursor != '\0') return -1;
    *path_length = count;
    return 0;
}

static int path_cost(const Car *car, const Cell path[], int path_length,
                     const Config *config, const Car cars[], int car_count,
                     int limit, int *forward_steps)
{
    /* Validate against a scratch occupancy map before mutating shared state. */
    bool seen[MAX_LANES][MAX_CELLS] = {{false}};
    int lane = car->lane;
    int position = car->position;
    int cost = 0;
    *forward_steps = 0;
    seen[lane][position] = true;

    for (int i = 0; i < path_length; ++i) {
        int next_lane = path[i].lane;
        int next_position = path[i].position;
        if (next_lane < 0 || next_lane >= config->lanes ||
            next_position < 0 || next_position >= config->cells ||
            seen[next_lane][next_position]) {
            return -1;
        }
        for (int c = 0; c < car_count; ++c) {
            if (cars[c].finished || cars[c].retired || cars[c].id == car->id) {
                continue;
            }
            if (cars[c].lane == next_lane &&
                cars[c].position == next_position) {
                return -1;
            }
        }

        if (next_lane == lane &&
            next_position == (position + 1) % config->cells) {
            ++cost;
            ++*forward_steps;
        } else if (next_position == position &&
                   abs(next_lane - lane) == 1) {
            cost += next_lane < lane ? 1 : 3;
        } else {
            return -1;
        }
        if (cost > limit) return -1;
        seen[next_lane][next_position] = true;
        lane = next_lane;
        position = next_position;
    }
    return cost;
}

static int request_move(int fd, Observer observers[], const Config *config,
                        Car cars[], int car_count, int car_index,
                        int round_number, int limit, int *path_length,
                        Cell path[], bool *blocked)
{
    *blocked = false;
    char occupancy[MAX_LANES * MAX_CELLS + 1];
    encode_occupancy(config, cars, car_count, occupancy);
    char message[MAX_MESSAGE];
    snprintf(message, sizeof(message), "MOVE %d %d %d %d %d %d %d %s",
             round_number, cars[car_index].id, cars[car_index].lane,
             cars[car_index].position, limit, config->lanes, config->cells,
             occupancy);

    for (int attempt = 0; attempt < DRIVER_RETRIES && running; ++attempt) {
        if (send_message(fd, &cars[car_index].address, message) != 0) {
            perror("sendto");
            continue;
        }
        int64_t deadline = monotonic_ms() + DRIVER_TIMEOUT_MS;
        while (running) {
            int64_t remaining = deadline - monotonic_ms();
            if (remaining <= 0) break;
            struct pollfd descriptor = {.fd = fd, .events = POLLIN};
            int ready = poll(&descriptor, 1, (int)remaining);
            if (ready < 0) {
                if (errno == EINTR) continue;
                perror("poll");
                return -1;
            }
            if (ready == 0) break;

            char incoming[MAX_MESSAGE];
            struct sockaddr_in source;
            socklen_t source_length = sizeof(source);
            ssize_t received = recvfrom(fd, incoming, sizeof(incoming) - 1, 0,
                                        (struct sockaddr *)&source,
                                        &source_length);
            if (received < 0) {
                if (errno == EINTR) continue;
                perror("recvfrom");
                return -1;
            }
            incoming[received] = '\0';
            if (strncmp(incoming, "OBS ", 4) == 0) {
                handle_observer_message(incoming, &source, observers, fd,
                                        config, cars, car_count, round_number);
                continue;
            }
            if (strncmp(incoming, "HELLO ", 6) == 0) {
                handle_hello(incoming, &source, cars, car_count, fd);
                continue;
            }
            if (!same_address(&source, &cars[car_index].address)) continue;
            if (parse_reply(incoming, round_number, cars[car_index].id, path,
                            path_length) == 0) {
                int forward_steps = 0;
                int cost = path_cost(&cars[car_index], path, *path_length,
                                     config, cars, car_count, limit,
                                     &forward_steps);
                if (cost >= 0) {
                    *blocked = *path_length == 0;
                    return cost;
                }
                emit(observers, fd,
                     "Судья отклонил недопустимый маршрут машины %d.",
                     cars[car_index].id);
                *path_length = 0;
                return 0;
            }
        }
    }
    emit(observers, fd, "Нет ответа от машины %d: фиксируется нулевой ход.",
         cars[car_index].id);
    *path_length = 0;
    return 0;
}

static int apply_path(Car *car, const Cell path[], int path_length,
                      const Config *config, Observer observers[], int fd,
                      int round_number, int finish_distance)
{
    /* Apply one cell at a time so a car stops exactly on its finish cell. */
    int spent = 0;
    for (int i = 0; i < path_length; ++i) {
        bool passed_lap = false;
        if (path[i].lane == car->lane &&
            path[i].position == (car->position + 1) % config->cells) {
            ++car->progress;
            ++spent;
            passed_lap = car->progress % config->cells == 0;
        } else if (path[i].lane != car->lane) {
            int lane_cost = path[i].lane < car->lane ? 1 : 3;
            spent += lane_cost;
            emit(observers, fd,
                 "РАУНД %d: машина %d переходит с дорожки %d на дорожку %d "
                 "(стоимость бокового перехода %d).",
                 round_number, car->id, car->lane + 1, path[i].lane + 1,
                 lane_cost);
        }
        car->lane = path[i].lane;
        car->position = path[i].position;
        emit(observers, fd,
             "РАУНД %d: машина %d проходит клетку %d на дорожке %d.",
             round_number, car->id, car->position, car->lane + 1);
        if (passed_lap) {
            emit(observers, fd, "МАШИНА %d ПРОШЛА КРУГ %d.",
                 car->id, car->progress / config->cells);
        }
        if (car->progress >= finish_distance) {
            break;
        }
    }
    car->last_move = spent;
    emit(observers, fd,
         "РАУНД %d: машина %d потратила %d единиц движения; позиция "
         "(дорожка %d, клетка %d), прогресс %d.",
         round_number, car->id, spent, car->lane + 1, car->position,
         car->progress);
    return spent;
}

static int request_and_apply_move(int fd, Observer observers[],
                                  const Config *config, Car cars[],
                                  int car_count, int car_index,
                                  int round_number, int limit)
{
    Cell path[MAX_PATH];
    int path_length = 0;
    bool blocked = false;
    int cost = request_move(fd, observers, config, cars, car_count,
                            car_index, round_number, limit, &path_length, path,
                            &blocked);
    if (cost < 0) return -1;
    if (path_length == 0) {
        if (blocked) {
            emit(observers, fd,
                 "БЛОКИРОВКА: у машины %d нет допустимого свободного хода; "
                 "фиксируется нулевой ход и сход после раунда.",
                 cars[car_index].id);
        } else {
            emit(observers, fd,
                 "РАУНД %d: машина %d совершила нулевой ход и сойдет после раунда.",
                 round_number, cars[car_index].id);
        }
        cars[car_index].last_move = 0;
        cars[car_index].retire_after_round = true;
        return 0;
    }

    int actual_cost = apply_path(&cars[car_index], path, path_length, config,
                                 observers, fd, round_number,
                                 config->laps * config->cells);
    if (cars[car_index].progress >= config->laps * config->cells) {
        cars[car_index].finished = true;
        static int finish_counter = 0;
        cars[car_index].finish_order = ++finish_counter;
        emit(observers, fd, "ФИНИШ: машина %d (команда %d) завершила гонку.",
             cars[car_index].id, cars[car_index].team + 1);
    }
    return actual_cost;
}

static int compare_car_rank(const Car *left, const Car *right,
                            bool retired_after_active)
{
    int left_group = left->finished ? 0 :
                     (retired_after_active && left->retired ? 2 : 1);
    int right_group = right->finished ? 0 :
                      (retired_after_active && right->retired ? 2 : 1);
    if (left_group != right_group) return left_group - right_group;
    if (left->finished && right->finished &&
        left->finish_order != right->finish_order) {
        return left->finish_order - right->finish_order;
    }
    if (left->progress != right->progress) {
        return left->progress > right->progress ? -1 : 1;
    }
    if (left->lane != right->lane) return left->lane - right->lane;
    return left->id - right->id;
}

static void sort_car_rankings(Car cars[], int car_count,
                              bool retired_after_active)
{
    for (int i = 1; i < car_count; ++i) {
        Car value = cars[i];
        int j = i;
        while (j > 0 &&
               compare_car_rank(&value, &cars[j - 1],
                                retired_after_active) < 0) {
            cars[j] = cars[j - 1];
            --j;
        }
        cars[j] = value;
    }
}

typedef struct {
    int id;
    int total_places;
    int best_place;
} TeamStanding;

static void sort_team_rankings(TeamStanding teams[], int team_count,
                               bool rank_by_best_car)
{
    for (int i = 1; i < team_count; ++i) {
        TeamStanding value = teams[i];
        int j = i;
        while (j > 0) {
            const TeamStanding *previous = &teams[j - 1];
            bool precedes = rank_by_best_car
                                ? (value.best_place < previous->best_place ||
                                   (value.best_place == previous->best_place &&
                                    value.total_places < previous->total_places))
                                : (value.total_places < previous->total_places ||
                                   (value.total_places == previous->total_places &&
                                    value.best_place < previous->best_place));
            if (!precedes &&
                (value.total_places != previous->total_places ||
                 value.best_place != previous->best_place)) {
                break;
            }
            if (value.total_places == previous->total_places &&
                value.best_place == previous->best_place &&
                value.id >= previous->id) {
                break;
            }
            teams[j] = teams[j - 1];
            --j;
        }
        teams[j] = value;
    }
}

static void emit_team_rankings(Observer observers[], int fd, const Config *config,
                               const Car cars[], int car_count)
{
    TeamStanding teams[MAX_CARS] = {{0}};
    int team_count = config->teams;
    for (int team = 0; team < team_count; ++team) {
        teams[team].id = team;
        teams[team].best_place = car_count + 1;
    }
    for (int place = 0; place < car_count; ++place) {
        TeamStanding *standing = &teams[cars[place].team];
        standing->total_places += place + 1;
        if (standing->best_place > place + 1) {
            standing->best_place = place + 1;
        }
    }
    sort_team_rankings(teams, team_count, config->team_rank_by_best_car);
    emit(observers, fd, "ИТОГОВАЯ КЛАССИФИКАЦИЯ КОМАНД (по %s):",
         config->team_rank_by_best_car
             ? "лучшему автомобилю, затем сумме мест"
             : "сумме мест автомобилей, меньшее значение лучше");
    for (int i = 0; i < team_count; ++i) {
        emit(observers, fd,
             "%d. Команда %d: сумма мест %d, лучший автомобиль — место %d.",
             i + 1, teams[i].id + 1, teams[i].total_places,
             teams[i].best_place);
    }
}

static void send_shutdown(int fd, Observer observers[], const Car cars[],
                          int car_count)
{
    ShutdownRecipient recipients[MAX_CARS + MAX_OBSERVERS];
    int recipient_count = 0;
    for (int i = 0; i < car_count; ++i) {
        if (cars[i].connected) {
            recipients[recipient_count++] =
                (ShutdownRecipient){.address = cars[i].address};
        }
    }
    for (int i = 0; i < MAX_OBSERVERS; ++i) {
        if (observers[i].used) {
            recipients[recipient_count++] =
                (ShutdownRecipient){.address = observers[i].address};
        }
    }

    /* UDP can drop datagrams, so retry shutdown until clients acknowledge it. */
    for (int attempt = 0; attempt < 3; ++attempt) {
        int pending = 0;
        for (int i = 0; i < recipient_count; ++i) {
            if (recipients[i].acknowledged) continue;
            (void)send_message(fd, &recipients[i].address, "SHUTDOWN");
            ++pending;
        }
        if (pending == 0) break;

        int64_t deadline = monotonic_ms() + 250;
        while (pending > 0) {
            int64_t remaining = deadline - monotonic_ms();
            if (remaining <= 0) break;
            struct pollfd descriptor = {.fd = fd, .events = POLLIN};
            int ready = poll(&descriptor, 1, (int)remaining);
            if (ready < 0) {
                if (errno == EINTR) continue;
                break;
            }
            if (ready == 0) break;
            char message[MAX_MESSAGE];
            struct sockaddr_in source;
            socklen_t source_length = sizeof(source);
            ssize_t received = recvfrom(fd, message, sizeof(message) - 1, 0,
                                        (struct sockaddr *)&source,
                                        &source_length);
            if (received < 0) {
                if (errno == EINTR) continue;
                break;
            }
            message[received] = '\0';
            if (strcmp(message, "ACK SHUTDOWN") != 0) continue;
            for (int i = 0; i < recipient_count; ++i) {
                if (!recipients[i].acknowledged &&
                    same_address(&source, &recipients[i].address)) {
                    recipients[i].acknowledged = true;
                    --pending;
                    break;
                }
            }
        }
    }
}

static int run_server(int argc, char **argv)
{
    Config config;
    struct sockaddr_in bind_address;
    if (parse_server_args(argc, argv, &config, &bind_address) != 0) {
        print_usage(argv[0]);
        return 2;
    }

    int fd = make_udp_socket();
    if (fd < 0) return 1;
    if (bind(fd, (const struct sockaddr *)&bind_address,
             sizeof(bind_address)) != 0) {
        perror("bind");
        close(fd);
        return 1;
    }

    Car cars[MAX_CARS] = {{0}};
    int car_count = config.teams * config.cars_per_team;
    for (int i = 0; i < car_count; ++i) {
        cars[i].id = i;
        cars[i].team = i / config.cars_per_team;
    }
    int start_order[MAX_CARS];
    for (int i = 0; i < car_count; ++i) start_order[i] = i;
    unsigned int random_state = config.seed;
    if (config.random_start) {
        for (int i = car_count - 1; i > 0; --i) {
            int j = (int)(rand_r(&random_state) % (unsigned int)(i + 1));
            int temporary = start_order[i];
            start_order[i] = start_order[j];
            start_order[j] = temporary;
        }
    }
    for (int slot = 0; slot < car_count; ++slot) {
        Car *car = &cars[start_order[slot]];
        car->start_offset = slot;
        /* Starting-grid spacing must not count toward the race distance. */
        car->progress = 0;
        car->lane = config.lanes - 1;
        car->position = modulo(-slot, config.cells);
    }

    Observer observers[MAX_OBSERVERS] = {{0}};
    char address_text[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &bind_address.sin_addr, address_text, sizeof(address_text));
    emit(observers, fd,
         "СЕРВЕР ГОТОВ: UDP %s:%u; ожидается машин: %d; трасса: %d дорожки, "
         "%d клеток, %d кругов.",
         address_text, ntohs(bind_address.sin_port), car_count,
         config.lanes, config.cells, config.laps);

    int64_t startup_deadline = config.startup_timeout == 0
                                   ? INT64_MAX
                                   : monotonic_ms() +
                                         (int64_t)config.startup_timeout * 1000;
    while (running && registered_cars(cars, car_count) < car_count) {
        if (monotonic_ms() >= startup_deadline) {
            emit(observers, fd,
                 "Тайм-аут запуска: зарегистрированы %d из %d машин.",
                 registered_cars(cars, car_count), car_count);
            send_shutdown(fd, observers, cars, car_count);
            close(fd);
            return 1;
        }
        struct pollfd descriptor = {.fd = fd, .events = POLLIN};
        int ready = poll(&descriptor, 1, 1000);
        if (ready < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            close(fd);
            return 1;
        }
        if (ready == 0) continue;
        char message[MAX_MESSAGE];
        struct sockaddr_in source;
        socklen_t source_length = sizeof(source);
        ssize_t received = recvfrom(fd, message, sizeof(message) - 1, 0,
                                    (struct sockaddr *)&source, &source_length);
        if (received < 0) {
            if (errno == EINTR) continue;
            perror("recvfrom");
            close(fd);
            return 1;
        }
        message[received] = '\0';
        handle_control_message(message, &source, observers, fd, &config,
                               cars, car_count, 0);
    }

    if (!running) {
        send_shutdown(fd, observers, cars, car_count);
        close(fd);
        return 0;
    }

    emit(observers, fd,
         "СТАРТ: жеребьевка определила порядок машин; все водители подключены.");
    for (int i = 0; i < car_count; ++i) {
        emit(observers, fd,
             "Стартовая позиция: машина %d (команда %d), внешняя дорожка, "
             "клетка %d.",
             cars[i].id, cars[i].team + 1, cars[i].position);
    }
    draw_track(observers, fd, &config, cars, car_count);

    int completed_rounds = 0;
    for (int round_number = 1;
         running && round_number <= config.max_rounds &&
         active_cars(cars, car_count) > 0;
         ++round_number) {
        completed_rounds = round_number;
        int order[MAX_CARS];
        int order_count = build_round_order(cars, car_count, order);
        char order_text[512] = {0};
        format_order(order, order_count, cars, order_text, sizeof(order_text));
        emit(observers, fd, "РАУНД %d. Порядок хода: %s.",
             round_number, order_text);

        int previous_move = 0;
        for (int position = 0; position < order_count && running; ++position) {
            int car_index = order[position];
            int limit;
            if (position == 0) {
                limit = 4;
            } else {
                limit = previous_move + (position == 1 ? 2 : 1);
            }
            if (limit > MAX_PATH) limit = MAX_PATH;
            emit(observers, fd,
                 "ХОД: машина %d, допустимый расход движения от 1 до %d.",
                 cars[car_index].id, limit);
            int move_cost = request_and_apply_move(
                fd, observers, &config, cars, car_count, car_index,
                round_number, limit);
            if (move_cost < 0) {
                running = 0;
                break;
            }
            previous_move = move_cost;
            draw_track(observers, fd, &config, cars, car_count);
        }

        if (!running) break;
        for (int i = 0; i < car_count; ++i) {
            if (cars[i].retire_after_round) {
                cars[i].retire_after_round = false;
                cars[i].retired = true;
                emit(observers, fd, "СХОД: машина %d покидает трассу.",
                     cars[i].id);
            }
        }
        emit(observers, fd, "РАУНД %d ЗАВЕРШЕН. На трассе осталось машин: %d.",
             round_number, active_cars(cars, car_count));
        draw_track(observers, fd, &config, cars, car_count);
        if (active_cars(cars, car_count) > 0 && config.delay_ms > 0) {
            struct timespec delay = {
                .tv_sec = config.delay_ms / 1000,
                .tv_nsec = (long)(config.delay_ms % 1000) * 1000000L
            };
            (void)nanosleep(&delay, NULL);
        }
    }

    if (running) {
        if (active_cars(cars, car_count) > 0) {
            emit(observers, fd,
                 "Достигнут предел в %d раундов; гонка остановлена.",
                 config.max_rounds);
        } else {
            emit(observers, fd, "ГОНКА ЗАВЕРШЕНА за %d раундов.",
                 completed_rounds);
        }
        sort_car_rankings(cars, car_count, config.retired_after_active);
        emit(observers, fd, "ИТОГОВАЯ КЛАССИФИКАЦИЯ (финиш, затем прогресс):");
        for (int i = 0; i < car_count; ++i) {
            emit(observers, fd,
                 "%d. Машина %d, команда %d: %s; прогресс %d, дорожка %d.",
                 i + 1, cars[i].id, cars[i].team + 1, car_state(&cars[i]),
                 cars[i].progress, cars[i].lane + 1);
        }
        emit_team_rankings(observers, fd, &config, cars, car_count);
    } else {
        emit(observers, fd, "Сервер остановлен пользователем.");
    }
    send_shutdown(fd, observers, cars, car_count);
    close(fd);
    return 0;
}

static int parse_driver_args(int argc, char **argv,
                             struct sockaddr_in *server_address,
                             int *car_id, const char **strategy,
                             unsigned int *seed)
{
    *strategy = "fast";
    *seed = (unsigned int)time(NULL);
    if (argc < 5 ||
        resolve_ipv4(argv[2], argv[3], false, server_address) != 0 ||
        parse_int(argv[4], 0, MAX_CARS - 1, car_id) != 0) {
        return -1;
    }
    for (int i = 5; i < argc; i += 2) {
        if (i + 1 >= argc) return -1;
        if (strcmp(argv[i], "--strategy") == 0) {
            if (strcmp(argv[i + 1], "fast") != 0 &&
                strcmp(argv[i + 1], "random") != 0) return -1;
            *strategy = argv[i + 1];
        } else if (strcmp(argv[i], "--seed") == 0) {
            if (parse_seed(argv[i + 1], seed) != 0) return -1;
        } else {
            return -1;
        }
    }
    return 0;
}

static int choose_move(const char *message, int expected_id,
                       unsigned int *random_state, bool random_strategy,
                       char *reply, size_t reply_size)
{
    int round_number = -1, id = -1, lane = -1, position = -1;
    int limit = -1, lanes = -1, cells = -1;
    char occupancy[MAX_LANES * MAX_CELLS + 1];
    if (sscanf(message, "MOVE %d %d %d %d %d %d %d %1024s",
               &round_number, &id, &lane, &position, &limit, &lanes, &cells,
               occupancy) != 8 ||
        id != expected_id || lanes < 2 || lanes > MAX_LANES ||
        cells < 4 || cells > MAX_CELLS || lane < 0 || lane >= lanes ||
        position < 0 || position >= cells || limit < 1 ||
        strlen(occupancy) != (size_t)(lanes * cells)) {
        return -1;
    }

    bool occupied[MAX_LANES][MAX_CELLS] = {{false}};
    for (int l = 0; l < lanes; ++l) {
        for (int p = 0; p < cells; ++p) {
            char value = occupancy[l * cells + p];
            if (value != '0' && value != '1') return -1;
            occupied[l][p] = value == '1';
        }
    }

    Cell path[MAX_PATH];
    bool seen[MAX_LANES][MAX_CELLS] = {{false}};
    seen[lane][position] = true;
    int path_length = 0;
    int spent = 0;
    while (path_length < MAX_PATH) {
        Cell options[3];
        int costs[3];
        int option_count = 0;
        int forward = (position + 1) % cells;
        if (!occupied[lane][forward] && !seen[lane][forward] &&
            spent + 1 <= limit) {
            options[option_count] = (Cell){lane, forward};
            costs[option_count++] = 1;
        }
        if (lane > 0 && !occupied[lane - 1][position] &&
            !seen[lane - 1][position] && spent + 1 <= limit) {
            options[option_count] = (Cell){lane - 1, position};
            costs[option_count++] = 1;
        }
        if (lane + 1 < lanes && !occupied[lane + 1][position] &&
            !seen[lane + 1][position] && spent + 3 <= limit) {
            options[option_count] = (Cell){lane + 1, position};
            costs[option_count++] = 3;
        }
        if (option_count == 0) break;
        if (random_strategy && path_length > 0 &&
            rand_r(random_state) % 4U == 0U) {
            break;
        }

        int choice = 0;
        if (random_strategy) {
            choice = (int)(rand_r(random_state) % (unsigned int)option_count);
        } else {
            for (int i = 0; i < option_count; ++i) {
                if (options[i].lane == lane && options[i].position == forward) {
                    choice = i;
                    break;
                }
            }
        }
        lane = options[choice].lane;
        position = options[choice].position;
        spent += costs[choice];
        path[path_length++] = options[choice];
        seen[lane][position] = true;
    }

    int written = snprintf(reply, reply_size, "REPLY %d %d %d",
                           round_number, expected_id, path_length);
    if (written < 0 || (size_t)written >= reply_size) return -1;
    size_t used = (size_t)written;
    for (int i = 0; i < path_length; ++i) {
        written = snprintf(reply + used, reply_size - used, " %d,%d",
                           path[i].lane, path[i].position);
        if (written < 0 || (size_t)written >= reply_size - used) return -1;
        used += (size_t)written;
    }
    return round_number;
}

static int run_driver(int argc, char **argv)
{
    struct sockaddr_in server_address;
    int car_id = -1;
    const char *strategy = NULL;
    unsigned int seed = 0;
    if (parse_driver_args(argc, argv, &server_address, &car_id,
                          &strategy, &seed) != 0) {
        print_usage(argv[0]);
        return 2;
    }

    int fd = make_udp_socket();
    if (fd < 0) return 1;
    char hello[64];
    snprintf(hello, sizeof(hello), "HELLO %d %s", car_id, strategy);
    bool ready = false;
    while (running && !ready) {
        (void)send_message(fd, &server_address, hello);
        struct pollfd descriptor = {.fd = fd, .events = POLLIN};
        int result = poll(&descriptor, 1, 1000);
        if (result < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            close(fd);
            return 1;
        }
        if (result == 0) continue;
        char message[MAX_MESSAGE];
        ssize_t received = recvfrom(fd, message, sizeof(message) - 1, 0, NULL, NULL);
        if (received < 0) {
            if (errno == EINTR) continue;
            perror("recvfrom");
            close(fd);
            return 1;
        }
        message[received] = '\0';
        if (strncmp(message, "WELCOME ", 8) == 0) {
            ready = true;
        } else if (strncmp(message, "ERROR ", 6) == 0) {
            fprintf(stderr, "Сервер отклонил подключение: %s\n", message + 6);
            close(fd);
            return 1;
        }
    }
    if (!ready) {
        close(fd);
        return 0;
    }
    printf("Водитель машины %d подключен, стратегия: %s.\n", car_id, strategy);
    fflush(stdout);
    bool random_strategy = strcmp(strategy, "random") == 0;
    int last_round = -1;
    char last_reply[MAX_MESSAGE] = {0};
    unsigned int random_state = seed;

    while (running) {
        struct pollfd descriptor = {.fd = fd, .events = POLLIN};
        int result = poll(&descriptor, 1, 1000);
        if (result < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            close(fd);
            return 1;
        }
        if (result == 0) continue;
        char message[MAX_MESSAGE];
        struct sockaddr_in source;
        socklen_t source_length = sizeof(source);
        ssize_t received = recvfrom(fd, message, sizeof(message) - 1, 0,
                                    (struct sockaddr *)&source, &source_length);
        if (received < 0) {
            if (errno == EINTR) continue;
            perror("recvfrom");
            close(fd);
            return 1;
        }
        message[received] = '\0';
        if (!same_address(&source, &server_address)) continue;
        if (strcmp(message, "SHUTDOWN") == 0) {
            (void)send_message(fd, &server_address, "ACK SHUTDOWN");
            printf("Гонка завершена; водитель %d отключается.\n", car_id);
            break;
        }
        if (strncmp(message, "MOVE ", 5) != 0) continue;

        int round_number = -1;
        int parsed = sscanf(message, "MOVE %d", &round_number);
        if (parsed != 1) continue;
        if (round_number == last_round && last_reply[0] != '\0') {
            (void)send_message(fd, &server_address, last_reply);
            continue;
        }
        int computed_round = choose_move(message, car_id, &random_state,
                                         random_strategy, last_reply,
                                         sizeof(last_reply));
        if (computed_round < 0) {
            fprintf(stderr, "Получен некорректный запрос движения.\n");
            continue;
        }
        last_round = computed_round;
        printf("Машина %d выбирает маршрут в раунде %d: %s\n",
               car_id, last_round, last_reply);
        fflush(stdout);
        (void)send_message(fd, &server_address, last_reply);
    }
    close(fd);
    return 0;
}

static int run_observer(int argc, char **argv)
{
    struct sockaddr_in server_address;
    if (argc != 4 ||
        resolve_ipv4(argv[2], argv[3], false, &server_address) != 0) {
        print_usage(argv[0]);
        return 2;
    }
    int fd = make_udp_socket();
    if (fd < 0) return 1;
    bool ready = false;
    int64_t last_ping = 0;

    while (running) {
        int64_t now = monotonic_ms();
        if (!ready || now - last_ping >= 3000) {
            (void)send_message(fd, &server_address,
                               ready ? "OBS PING" : "OBS JOIN");
            last_ping = now;
        }
        struct pollfd descriptor = {.fd = fd, .events = POLLIN};
        int result = poll(&descriptor, 1, 500);
        if (result < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            close(fd);
            return 1;
        }
        if (result == 0) continue;
        char message[MAX_MESSAGE];
        struct sockaddr_in source;
        socklen_t source_length = sizeof(source);
        ssize_t received = recvfrom(fd, message, sizeof(message) - 1, 0,
                                    (struct sockaddr *)&source, &source_length);
        if (received < 0) {
            if (errno == EINTR) continue;
            perror("recvfrom");
            close(fd);
            return 1;
        }
        message[received] = '\0';
        if (!same_address(&source, &server_address)) continue;
        if (strcmp(message, "OBS READY") == 0) {
            if (!ready) {
                printf("Наблюдатель подключен. События гонки:\n");
                fflush(stdout);
            }
            ready = true;
        } else if (strcmp(message, "SHUTDOWN") == 0) {
            (void)send_message(fd, &server_address, "ACK SHUTDOWN");
            puts("Сервер завершил работу.");
            break;
        } else if (strncmp(message, "EV ", 3) == 0) {
            printf("%s\n", message + 3);
            fflush(stdout);
        } else if (strcmp(message, "OBS FULL") == 0) {
            fprintf(stderr, "Сервер не принимает новых наблюдателей.\n");
            close(fd);
            return 1;
        }
    }
    if (ready) (void)send_message(fd, &server_address, "OBS LEAVE");
    close(fd);
    return 0;
}

int main(int argc, char **argv)
{
    if (argc < 2) {
        print_usage(argv[0]);
        return 2;
    }
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);

    if (strcmp(argv[1], "server") == 0) return run_server(argc, argv);
    if (strcmp(argv[1], "driver") == 0) return run_driver(argc, argv);
    if (strcmp(argv[1], "observer") == 0) return run_observer(argc, argv);

    print_usage(argv[0]);
    return 2;
}
