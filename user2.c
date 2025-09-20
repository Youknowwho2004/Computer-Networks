// Assignment 4 Submission
// Name: Shivva sainaga pranav
// Roll number: 22CS10073
#include "k_socket.h"

int main(){
    int sockfd;
    struct sockaddr_in src_addr, dst_addr;
    if((sockfd = k_socket(AF_INET, SOCK_KTP, 0)) == -1) {
        perror("k_socket creation error");
        exit(1);
    }
    src_addr.sin_family = AF_INET;
    src_addr.sin_port = htons(5002);
    src_addr.sin_addr.s_addr=inet_addr("127.0.0.1");

    dst_addr.sin_family = AF_INET;
    dst_addr.sin_port = htons(5001);
    dst_addr.sin_addr.s_addr=inet_addr("127.0.0.1");

    if(k_bind(sockfd, &src_addr, &dst_addr) == -1) {
        printf("Error in binding\n");
        exit(1);
    }

    FILE* fp;
    if((fp = fopen("k_recv.txt", "w")) == NULL) {
        perror("fopen");
        exit(1);
    }
    // sleep(30);
    char buf[MAXBUF+1];
    int len;
    while(1){
        int len1=sizeof(dst_addr);
        while((len = k_recvfrom(sockfd, buf, MAXBUF, 0, &dst_addr, (socklen_t*)&len1)) == 0);
        if(len == -1) {
            perror("k_recvfrom");
            exit(1);
        }
        buf[len] = '\0';
        if(!strcmp(buf, "FINACK")) break;
        fprintf(fp, "%s", buf);
        // printf("Received User2 : %s\n", buf);
        fflush(fp);
    }
    fclose(fp);
    printf("File received\n");
    sleep(100);
    if(k_close(sockfd) == -1) {
        perror("k_close");
        exit(1);
    }
    return 0;
}