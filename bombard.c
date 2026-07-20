#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <netinet/tcp.h>
#include <stdatomic.h>

#define THREADS 500
#define MESSAGE "IO_TASK"
#define MSG_LEN 7

atomic_long total_requests = 0;
int port = 8080;

void* bombard(void* arg) {
    struct sockaddr_in server_addr;
    char buffer[32];

    while(1) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) continue;

        int opt = 1;
        setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));

        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons(port);
        inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

        if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
            close(sock);
            continue;
        }

        while(1) {
            if (send(sock, MESSAGE, MSG_LEN, 0) < 0) break;
            if (recv(sock, buffer, sizeof(buffer), 0) <= 0) break;
            atomic_fetch_add(&total_requests, 1);
        }
        close(sock);
    }
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc > 1) port = atoi(argv[1]);
    printf("Starting C Load Tester on port %d with %d threads...\n", port, THREADS);

    pthread_t threads[THREADS];
    for (int i = 0; i < THREADS; i++) {
        pthread_create(&threads[i], NULL, bombard, NULL);
    }
    while(1) sleep(100);
    return 0;
}