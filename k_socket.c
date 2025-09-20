// Assignment 4 Submission
// Name: Shivva sainaga pranav
// Roll number: 22CS10073
#include"k_socket.h"
#include<time.h>


int mutex1=0,mutex2=0,mutex3=0;
int error=SUCCESS;

ktp_socket* SM;
struct sembuf pop,vop;

void init(){
    int key=ftok("/",65);

    int shmid=shmget(key,MAXIMUM_SOCKETS * sizeof(ktp_socket),0777);
    SM=(ktp_socket*)shmat(shmid,0,0);

    key=ftok("/",66);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex1=semget(key,1,0777);
    if(mutex1==-1){
        perror("semget2");
        exit(1);
    }

    key=ftok("/",67);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex2=semget(key,1,0777);
    if(mutex2==-1){
        perror("semget3");
        exit(1);
    }
    
    key=ftok("/",68);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex3=semget(key,1,0777);
    if(mutex3==-1){
        perror("semget4");
        exit(1);
    }

    pop.sem_num=0;
    vop.sem_num=0;
    pop.sem_flg=0;
    vop.sem_flg=0;
    pop.sem_op=-1;
    vop.sem_op=1;

    return;
}

void deinit(){
    shmdt(SM);
}

int k_socket(int domain,int type,int protocol){
    init();
    if(type!=SOCK_KTP){
        printf("Socket cannot be created socket type mismatch\n"); fflush(stdout);
        deinit();
        return -1;
    }
    P(mutex1);
    for(int i=0;i<MAXIMUM_SOCKETS;i++){
        if(SM[i].state==ISFREE){
            SM[i].state=CREATE_SOCKET;
            SM[i].domain=domain;
            V(mutex2);
            P(mutex3);

            SM[i].pid=getpid();
            printf("socket has been created\n"); fflush(stdout);
            V(mutex1);
            return i;
        }
    }
    V(mutex1);

    deinit();
    return -1;
}

int k_bind(int sockfdh, struct sockaddr_in *src_add,struct sockaddr_in *dest_add){
    init();
    int pos;
    P(mutex1);

    if(sockfdh<0 || sockfdh>MAXIMUM_SOCKETS || SM[sockfdh].state!=SOCKET_CREATED){
        printf("Error in binding %d %d\n",sockfdh,SM[sockfdh].state);
        V(mutex1);
        deinit();
        return -1;
    }
    
    SM[sockfdh].src_addr=*(src_add);
    SM[sockfdh].dest_addr=*(dest_add);
    SM[sockfdh].state=BEF_BIND;

    V(mutex2);
    P(mutex3);

    printf("Binding done\n"); fflush(stdout);
    V(mutex1);
    deinit();
    return 0;
}

int k_sendto(int sockfd, char* buf, int len, int flags, struct sockaddr_in *dest_addr,socklen_t addrlen){
    init();
    P(mutex1);
    if(SM[sockfd].state!=AFT_BIND || SM[sockfd].dest_addr.sin_addr.s_addr!=(*dest_addr).sin_addr.s_addr || SM[sockfd].dest_addr.sin_port!=(*dest_addr).sin_port){
        error=ENOTBOUND;
        printf("Socket not bound\n"); fflush(stdout);
        deinit();
        V(mutex1);
        return -1;
    }
    if(SM[sockfd].send_buf.buffer_cnt==10){
        error=ENOSPACE;
        deinit();
        V(mutex1);
        return 0;
    }

    int l;
    if(MAXBUF>sizeof(buf)){
        l=MAXBUF;
    }
    else{
        l=sizeof(buf);
    }
    memcpy(SM[sockfd].send_buf.buf[SM[sockfd].send_buf.write_ptr],buf,l);
    SM[sockfd].send_buf.sz[SM[sockfd].send_buf.write_ptr]=l;
    SM[sockfd].send_buf.buffer_cnt++;
    SM[sockfd].send_buf.unsent_cnt++;
    SM[sockfd].send_buf.write_ptr=(SM[sockfd].send_buf.write_ptr+1)%10;
    SM[sockfd].sender_cnt++;
    printf("Sent message: %d bytes\n",len);

    deinit();
    V(mutex1);
    return l;
}

int k_recvfrom(int sockfd, char *buf, size_t len, int flags, struct sockaddr_in *src_addr,socklen_t *addrlen){
    init();
    P(mutex1);
    if(SM[sockfd].state!=AFT_BIND ){
        error=ENOTBOUND;
        printf("Socket not bound\n"); fflush(stdout);
        deinit();
        V(mutex1);
        return -1;
    }

    if(SM[sockfd].recv_buf.buffer_cnt==0){
        deinit();
        V(mutex1);
        return 0;
    }
    int l;
    if(MAXBUF>sizeof(buf)){
        l=MAXBUF;
    }
    else{
        l=sizeof(buf);
    }
    memcpy(buf,SM[sockfd].recv_buf.buf[SM[sockfd].recv_buf.read_ptr],l);
    SM[sockfd].recv_buf.buffer_cnt--;
    printf("Recieved a message\n"); fflush(stdout);
    SM[sockfd].recv_buf.read_ptr=(SM[sockfd].recv_buf.read_ptr+1)%10;
    SM[sockfd].recv_window.window_size++;

    deinit();
    V(mutex1);
    return l;
}

int k_close(int sockfd){
    P(mutex1);
    if(sockfd<0 || sockfd>MAXIMUM_SOCKETS){
        printf("Socket does not exist to close\n"); fflush(stdout);
        V(mutex1);
        return -1;
    }
    init();

    SM[sockfd].transmmition_cnt=0;
    SM[sockfd].sender_cnt=0;
    SM[sockfd].send_buf.buffer_cnt=0;
    SM[sockfd].send_buf.unsent_cnt=0;
    SM[sockfd].recv_buf.buffer_cnt=0;
    SM[sockfd].send_buf.read_ptr=0;
    SM[sockfd].send_buf.write_ptr=0;
    SM[sockfd].send_buf.next_ptr=0;
    SM[sockfd].recv_buf.read_ptr=0;
    SM[sockfd].recv_buf.write_ptr=0;
    SM[sockfd].send_window.base=1; 
    SM[sockfd].send_window.next=1;
    SM[sockfd].send_window.window_size=10;
    SM[sockfd].recv_window.base=1;
    SM[sockfd].recv_window.window_size=10;
    SM[sockfd].last_sent=0;
    SM[sockfd].seq=0;
    SM[sockfd].aseq=0;
    SM[sockfd].state=TO_CLOSE;

    
    V(mutex2);
    P(mutex3);
    
    deinit();
    V(mutex1);
    return 0;
}   

