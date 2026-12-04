 // Windows (Winsock2) port of bombard.c — 500-thread raw TCP load generator.
// Servers self-report throughput; this client only fires IO_TASK request/reply.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#pragma comment(lib, "ws2_32.lib")

#define THREADS 500
#define MESSAGE "IO_TASK"
#define MSG_LEN 7

static int port = 8080;

static DWORD WINAPI bombard(LPVOID arg) {
    (void)arg;
    struct sockaddr_in server_addr;
    char buffer[32];

    while (1) {
        SOCKET sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (sock == INVALID_SOCKET) { Sleep(1); continue; }

        int opt = 1;
        setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, (const char*)&opt, sizeof(opt));

        memset(&server_addr, 0, sizeof(server_addr));
        server_addr.sin_family = AF_INET;
        server_addr.sin_port = htons((u_short)port);
        inet_pton(AF_INET, "127.0.0.1", &server_addr.sin_addr);

        if (connect(sock, (struct sockaddr*)&server_addr, sizeof(server_addr)) == SOCKET_ERROR) {
            closesocket(sock);
            Sleep(1);
            continue;
        }

        while (1) {
            if (send(sock, MESSAGE, MSG_LEN, 0) == SOCKET_ERROR) break;
            if (recv(sock, buffer, sizeof(buffer), 0) <= 0) break;
        }
        closesocket(sock);
    }
    return 0;
}

int main(int argc, char *argv[]) {
    if (argc > 1) port = atoi(argv[1]);

    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        fprintf(stderr, "WSAStartup failed\n");
        return 1;
    }

    printf("Starting C Load Tester on port %d with %d threads...\n", port, THREADS);

    for (int i = 0; i < THREADS; i++) {
        HANDLE t = CreateThread(NULL, 0, bombard, NULL, 0, NULL);
        if (t) CloseHandle(t);
    }
    Sleep(INFINITE);
    return 0;
}
