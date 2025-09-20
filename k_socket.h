// Assignment 4 Submission
// Name: Shivva sainaga pranav
// Roll number: 22CS10073
#include<stdio.h>
#include<stdlib.h>
#include<string.h>
#include<unistd.h>
#include<sys/sem.h>
#include<sys/ipc.h>
#include<sys/shm.h>
#include<sys/wait.h>
#include<sys/signal.h>
#include<arpa/inet.h>
#include<sys/socket.h>
#include <netinet/in.h>

#define P(s) semop(s,&pop,1)
#define V(s) semop(s,&vop,1)

#define MAXBUF 512
#define MAXIMUM_SOCKETS 10

#define T 5
#define DROP_PROB 0.15
#define MAXBUF 512
#define ISFREE 0
#define CREATE_SOCKET 1
#define SOCKET_CREATED 2
#define BEF_BIND 3
#define AFT_BIND 4
#define TO_CLOSE 5

#define SUCCESS 5678
#define ENOSPACE 5679
#define ENOTBOUND 5680
#define ENOMESSAGE 5681
#define SOCK_KTP 5682


typedef struct{
    int sent_buf[256];
    int base;
    int next; 
    int window_size;
}wind;

typedef struct{
    int rcv_buf[256];
    int base; // expected first packet
    int window_size;
}r_wind;

typedef struct{
    char buf[10][MAXBUF];
    int sz[10];
    int read_ptr;
    int write_ptr;
    int buffer_cnt;
}r_buffer;

typedef struct{
    char buf[10][MAXBUF];
    int sz[10];
    int buffer_cnt; // means the size of the buffer
    int unsent_cnt; // number of messages between next_ptr and write_ptr
    int read_ptr;
    int write_ptr;
    int next_ptr;
}buffer;

typedef struct{
    int seq;
    int is_ack;
    int data_len;
    char data[MAXBUF];
}packet;

typedef struct{
    int state;
    int pid;
    int sockfd;
    int domain;
    int seq;
    int aseq;
    struct sockaddr_in src_addr;
    struct sockaddr_in dest_addr;
    buffer send_buf;
    r_buffer recv_buf;
    r_wind recv_window;
    wind send_window;
    long long int last_sent;
    int flag;
    int transmmition_cnt;
    int sender_cnt;
}ktp_socket;

void init();
void deinit();
int k_socket(int domain, int type, int protocol);
int k_bind(int sockfd, struct sockaddr_in *src_addr,struct sockaddr_in *dest_addr);
int k_sendto(int sockfd, char *buf, int len, int flags, struct sockaddr_in *dest_addr,socklen_t addrlen);
int k_recvfrom(int sockfd, char *buf, size_t len, int flags, struct sockaddr_in *src_addr,socklen_t *addrlen);
int k_close(int sockfd);
