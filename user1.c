// Assignment 4 Submission
// Name: Shivva sainaga pranav
// Roll number: 22CS10073
#include "k_socket.h"

int main(){
    int sockfd;
    struct sockaddr_in src_addr, dst_addr;
    if((sockfd=k_socket(AF_INET,SOCK_KTP,0))==-1){
        perror("k_socket creation failed");
        exit(1);
    }
    src_addr.sin_family=AF_INET;
    src_addr.sin_port=htons(5001);
    src_addr.sin_addr.s_addr=inet_addr("127.0.0.1");
    dst_addr.sin_family=AF_INET;
    dst_addr.sin_port=htons(5002);
    dst_addr.sin_addr.s_addr=inet_addr("127.0.0.1");


    if(k_bind(sockfd,&src_addr,&dst_addr)==-1){
        perror("k_bind failed");
        exit(1);
    }

    FILE* fp;
    if((fp=fopen("k_send.txt","r"))==NULL){
        perror("fopen failed");
        exit(1);
    }

    while(1){
        char buf[MAXBUF];
        int len=fread(buf,1,MAXBUF,fp);
        if(len==0) break;
        buf[len]='\0';
        while(k_sendto(sockfd,buf,len,0,&dst_addr,sizeof(dst_addr))==0);
    }
    fclose(fp);
    char fin[]="FINACK";
    while(k_sendto(sockfd,fin,strlen(fin),0,&dst_addr,sizeof(dst_addr))==0);
    printf("File has been sent without errors\n");
    sleep(30);
    if(k_close(sockfd) == -1) {
        perror("k_close");
        exit(1);
    }
    return 0;
}