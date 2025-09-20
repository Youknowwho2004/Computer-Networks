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
#include<time.h>
#include<pthread.h>
#include<arpa/inet.h>
#include<sys/select.h>
#include<signal.h>
#include "k_socket.h"



pthread_t r,s,g,c;

int mutex1,mutex2,mutex3;
struct sembuf pop,vop;
ktp_socket *SM;


void init(){
    int key=ftok("/",65);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    int shmid=shmget(key,MAXIMUM_SOCKETS * sizeof(ktp_socket),0777|IPC_CREAT|IPC_EXCL);
    if(shmid==-1){
        perror("shmget1");
        exit(1);
    }
    SM=(ktp_socket*)shmat(shmid,0,0);
    key=ftok("/",66);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex1=semget(key,1,0777|IPC_CREAT|IPC_EXCL);
    if(mutex1==-1){
        perror("semget2");
        exit(1);
    }
    semctl(mutex1,0,SETVAL,1);

    key=ftok("/",67);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex2=semget(key,1,0777|IPC_CREAT|IPC_EXCL);
    if(mutex2==-1){
        perror("semget3");
        exit(1);
    }
    semctl(mutex2,0,SETVAL,0);
    key=ftok("/",68);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    mutex3=semget(key,1,0777|IPC_CREAT|IPC_EXCL);
    if(mutex3==-1){
        perror("semget4");
        exit(1);
    }
    semctl(mutex3,0,SETVAL,0);

    pop.sem_num=0;
    vop.sem_num=0;
    pop.sem_flg=0;
    vop.sem_flg=0;
    pop.sem_op=-1;
    vop.sem_op=1;
    return;
}

void signalHandler(int sig){
    shmdt(SM);
    int key = ftok("/", 65);
    if(key == -1) {
        perror("ftok");
        exit(1);
    }
    int shmid = shmget(key, MAXIMUM_SOCKETS * sizeof(ktp_socket), 0777);
    if(shmid == -1) {
        perror("shmget");
        exit(1);
    }
    shmctl(shmid,IPC_RMID,0);

    key = ftok("/", 66);
    if(key == -1) {
        perror("ftok");
        exit(1);
    }
    int mutex1 = semget(key, 1, 0777);
    if(mutex1 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex1,0,IPC_RMID,0);
    key=ftok("/",67);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    int mutex2 = semget(key, 1, 0777);
    if(mutex2 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex2,0,IPC_RMID,0);
    key=ftok("/",68);
    if(key==-1){
        perror("ftok");
        exit(1);
    }
    int mutex3 = semget(key, 1, 0777);
    if(mutex3 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex3,0,IPC_RMID,0);
    printf("Exiting....\n"); fflush(stdout);

    exit(0);

}

int dropmessages(float p){
    float random=(rand()%100)/100.0;
    return random < p ? 1 : 0;
}

void sendACK(int ksockfd,int seqno,int ack,char* buf,int sz){
    char temp[sz+2];
    temp[0]=('0'+seqno);
    temp[1]=('0'+ack);
    temp[2]='\0';
    memcpy(temp+2,buf,sz);
    int len=sizeof(SM[ksockfd].dest_addr);
    sendto(SM[ksockfd].sockfd,temp,MAXBUF+2,0,(struct sockaddr*)&SM[ksockfd].dest_addr,(socklen_t)len);
}

void *receive(void* arg){
    while(1){
        P(mutex1);
        int retval;
        fd_set rfds;
        struct timeval tv;
        FD_ZERO(&rfds);
        int maxval=0;
        for(int i=0;i<MAXIMUM_SOCKETS;i++){
            if(SM[i].state!=ISFREE){
                FD_SET(SM[i].sockfd,&rfds);
                if(maxval<SM[i].sockfd){
                    maxval=SM[i].sockfd;
                }
            }
        }
        tv.tv_sec=1;
        tv.tv_usec=0;
        V(mutex1);

        retval=select(maxval+1,&rfds,NULL,NULL,&tv);

        P(mutex1);
        packet rcv_packet;
        for(int i=0;i<MAXIMUM_SOCKETS;i++){
            int l;
            if(FD_ISSET(SM[i].sockfd,&rfds) && SM[i].state==AFT_BIND){
                int len=sizeof(SM[i].dest_addr);
                l=recvfrom(SM[i].sockfd,(void*)&rcv_packet,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t*)&len);
                if(dropmessages(DROP_PROB)){
                    printf("Socket %d: Dropped packet with seq number %d\n",i,rcv_packet.seq);
                    continue;
                }
                if(rcv_packet.is_ack==0){
                    int seq=rcv_packet.seq;
                    int data_len=rcv_packet.data_len;
                    char data[data_len];
                    memcpy(data,rcv_packet.data,data_len);
                    int flag=0;
                    // checking if it is out of range
                    for(int j=0;j<SM[i].recv_window.window_size;j++){
                        int k=(SM[i].recv_window.base+j)%256;
                        if(seq==k){
                            flag=1;
                            break;
                        }
                    }
                    if(!flag){
                        printf("Socket %d: Packet seq %d has been dropped (out of window)\n",i,seq);
                        packet ack;
                        ack.is_ack=1;
                        ack.seq=(SM[i].recv_window.base-1+256)%256;
                        ack.data_len=SM[i].recv_window.window_size;
                        printf("Socket %d: Sending acknowledgement packet for %d with window size %d\n",i,ack.seq,ack.data_len);
                        // send to using udp command
                        sendto(SM[i].sockfd,(void *)&ack,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                        continue;
                    }
                    printf("socket %d: Recieved a data packet with sequence number %d\n",i,seq);
                    // if in range for case that this is the expected packet
                    if(SM[i].recv_window.base==seq){
                        SM[i].recv_window.rcv_buf[SM[i].recv_window.base]=1;
                        memcpy(SM[i].recv_buf.buf[SM[i].recv_buf.write_ptr],data,data_len);
                        SM[i].recv_buf.sz[SM[i].recv_buf.write_ptr]=data_len;
                        for(int j=SM[i].recv_window.base;SM[i].recv_window.rcv_buf[j]==1;j=(j+1)%256){
                            SM[i].recv_buf.buffer_cnt++;
                            SM[i].recv_window.window_size--;
                            if(SM[i].recv_window.window_size==0){
                                SM[i].flag=1;
                            }
                            SM[i].recv_window.rcv_buf[j]=0;
                            SM[i].recv_buf.write_ptr=(SM[i].recv_buf.write_ptr+1)%10;
                            SM[i].recv_window.base=(SM[i].recv_window.base+1)%256;
                        }
                    }
                    // if it is offset number
                    else{
                        int offset=(seq-SM[i].recv_window.base+256)%256;
                        int to_be_placed=SM[i].recv_buf.write_ptr;
                        for(int j=0;j<offset;j++){
                            to_be_placed=(to_be_placed+1)%10;
                        }
                        SM[i].recv_window.rcv_buf[seq]=1;
                        memcpy(SM[i].recv_buf.buf[to_be_placed],data,data_len);
                        SM[i].recv_buf.sz[to_be_placed]=data_len;
                    }
                    // Make an acknowledge packet and send it to the sender
                    packet ack;
                    ack.is_ack=1;
                    ack.seq=(SM[i].recv_window.base-1+256)%256;
                    ack.data_len=SM[i].recv_window.window_size;
                    printf("Socket %d: Sending acknowledgement packet for %d with window size %d\n",i,ack.seq,ack.data_len);
                    // send to using udp command
                    sendto(SM[i].sockfd,(void *)&ack,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                }
                // if it is acknowledged packet
                else{
                    int seq=rcv_packet.seq;
                    int n_window_size=rcv_packet.data_len;
                    if(rcv_packet.is_ack==2){
                        printf("Socket %d: Recieved probe packet for %d with window size %d\n",i,rcv_packet.seq,n_window_size);
                        SM[i].send_window.window_size=n_window_size;
                        packet tmp;
                        tmp.seq=(256+SM[i].recv_window.base-1)%256;
                        tmp.is_ack=3;
                        tmp.data_len=SM[i].recv_window.window_size;
                        sendto(SM[i].sockfd,(void *)&tmp,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                        continue;
                    }
                    else if(rcv_packet.is_ack==3){
                        printf("Socket %d: Recieved acknokledgement for probe packet\n",i);
                        SM[i].flag=0;
                        continue;
                    }
                    int is_in_window=0;
                    for(int j=0;j<SM[i].send_window.window_size;j++){
                        if(seq==(SM[i].send_window.base+j)%256){
                            is_in_window=1;
                            break;
                        }
                    }
                    if(is_in_window){
                        printf("Socket %d: Recieved Acknowlegement packet for %d , window size %d\n",i,rcv_packet.seq,n_window_size);
                        while(SM[i].send_window.base!=(rcv_packet.seq+1)%256){
                            // 1 indicates that the packet has been sent
                            SM[i].send_window.sent_buf[SM[i].send_window.base]=1;
                            SM[i].send_window.base=(SM[i].send_window.base+1)%256;
                            SM[i].send_buf.read_ptr=(SM[i].send_buf.read_ptr+1)%10;
                            SM[i].send_buf.buffer_cnt--;
                        }
                        // printf("Changed the read pointer to %d\n",SM[i].send_buf.read_ptr);
                        SM[i].send_window.window_size=n_window_size;
                    }
                    else{
                        SM[i].send_window.window_size=n_window_size;
                        printf("Socket %d: Out of order acknowledge packet recieved %d\n",i,rcv_packet.seq);
                    }
                }
            }
        }
        V(mutex1);
    }
}


void *sender(void *arg){
    while(1){
        sleep(T/2);
        P(mutex1);
        for(int i=0;i<MAXIMUM_SOCKETS;i++){
            if(SM[i].state==AFT_BIND){
                long long currtime=time(NULL);
                if(currtime-SM[i].last_sent>=T){
                    int j=SM[i].send_window.base;

                    if(SM[i].recv_window.window_size>0 && SM[i].flag==1){
                        packet temp;
                        temp.seq=(256+SM[i].recv_window.base-1)%256;
                        temp.is_ack=2;
                        temp.data_len=SM[i].recv_window.window_size;
                        printf("Socket %d: Sending probe packet packet for %d with window size %d\n",i,temp.seq,temp.data_len);
                        sendto(SM[i].sockfd,(void *)&temp,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                    }

                    while(j!=SM[i].send_window.next){
                        packet temp;
                        temp.seq=j;
                        temp.is_ack=0;
                        temp.data_len=SM[i].send_buf.sz[(SM[i].send_buf.read_ptr+(j-SM[i].send_window.base+256)%256)%10];
                        printf("Socket %d: Resending packet with seq number %d base : %d next : %d\n",i,temp.seq,SM[i].send_window.base,SM[i].send_window.next);
                        memcpy(temp.data,SM[i].send_buf.buf[(SM[i].send_buf.read_ptr+(j-SM[i].send_window.base+256)%256)%10],temp.data_len);
                        sendto(SM[i].sockfd,(void *)&temp,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                        j=(j+1)%256;
                        SM[i].transmmition_cnt++;
                    }
                    SM[i].last_sent=currtime;
                }

                while(SM[i].send_buf.unsent_cnt>0 && SM[i].send_window.next!=(SM[i].send_window.base+SM[i].send_window.window_size)%256){
                    packet temp;
                    temp.seq=SM[i].send_window.next;
                    temp.is_ack=0;
                    temp.data_len=SM[i].send_buf.sz[SM[i].send_buf.next_ptr];
                    memcpy(temp.data,SM[i].send_buf.buf[SM[i].send_buf.next_ptr],temp.data_len);
                    SM[i].send_buf.unsent_cnt--;
                    SM[i].send_window.sent_buf[SM[i].send_window.next]=0;
                    SM[i].send_buf.next_ptr=(SM[i].send_buf.next_ptr+1)%10; 
                    SM[i].send_window.next=(SM[i].send_window.next+1)%256;
                    SM[i].last_sent=currtime;
                    SM[i].transmmition_cnt++;
                    printf("Socket %d: Sending packet with seq number %d\n",i,temp.seq);
                    sendto(SM[i].sockfd,(void *)&temp,sizeof(packet),0,(struct sockaddr*)&SM[i].dest_addr,(socklen_t)sizeof(SM[i].dest_addr));
                }
            }
        }
        V(mutex1);
    }
}

void *garbagecollector(void *arg){
    while(1){
        sleep(2*T);
        P(mutex2);
        for(int i=0;i<MAXIMUM_SOCKETS;i++){
            if(SM[i].state!=ISFREE){
                if(kill(SM[i].pid,0)==-1){
                    SM[i].state=ISFREE;
                    close(SM[i].sockfd);
                    printf("Closed Socket %d \n",i);
                }
            }
        }
        V(mutex2);
    }
}

void *helper(void *args){
    while(1){
        P(mutex2);
        for(int i=0;i<MAXIMUM_SOCKETS;i++){
            if(SM[i].state==CREATE_SOCKET){
                SM[i].sockfd=socket(AF_INET,SOCK_DGRAM,0);
                if(SM[i].sockfd==-1){
                    printf("Socket %d could not be created\n",i); fflush(stdout);
                }
                SM[i].state=SOCKET_CREATED;
                SM[i].transmmition_cnt=0;
                SM[i].sender_cnt=0;
                SM[i].recv_buf.buffer_cnt=0;
                SM[i].send_buf.unsent_cnt=0;
                SM[i].send_buf.buffer_cnt=0;
                SM[i].send_buf.unsent_cnt=0;
                SM[i].send_buf.read_ptr=0;
                SM[i].send_buf.write_ptr=0;
                SM[i].send_buf.next_ptr=0;
                SM[i].recv_buf.read_ptr=0;
                SM[i].recv_buf.write_ptr=0;
                SM[i].send_window.base=0; 
                SM[i].send_window.next=0;
                SM[i].send_window.window_size=10;
                SM[i].recv_window.base=0;
                SM[i].recv_window.window_size=10;
                SM[i].last_sent=0;
                SM[i].seq=0;
                SM[i].aseq=1;
                printf("Socket %d created: %d\n",i,SM[i].sockfd);
                break;
            }
            else if(SM[i].state==BEF_BIND){
                int bflag=0;
                if(bind(SM[i].sockfd,(struct sockaddr*)&(SM[i].src_addr),(socklen_t)(sizeof(SM[i].src_addr)))==-1){
                    perror("Bind didnt work properly\n"); fflush(stdout);
                    bflag=1;
                    break;
                }
                if(!bflag){
                    printf("Bind worked\n"); fflush(stdout);
                    SM[i].state=AFT_BIND;
                    printf("Socket %d bound to source %s : %d, destination %s:%d\n",i,inet_ntoa(SM[i].src_addr.sin_addr),ntohs(SM[i].src_addr.sin_port),inet_ntoa(SM[i].dest_addr.sin_addr),ntohs(SM[i].dest_addr.sin_port));
                }
                break;
            }
            else if(SM[i].state==TO_CLOSE){
                if(close(SM[i].sockfd)==-1){
                    printf("Could not close\n"); fflush(stdout);
                }
                SM[i].state=ISFREE;
                SM[i].transmmition_cnt=0;
                SM[i].sender_cnt=0;
                SM[i].recv_buf.buffer_cnt=0;
                SM[i].send_buf.buffer_cnt=0;
                SM[i].send_buf.unsent_cnt=0;
                SM[i].send_buf.read_ptr=0;
                SM[i].send_buf.write_ptr=0;
                SM[i].send_buf.next_ptr=0;
                SM[i].recv_buf.read_ptr=0;
                SM[i].recv_buf.write_ptr=0;
                SM[i].send_window.base=0; 
                SM[i].send_window.next=0;
                SM[i].send_window.window_size=10;
                SM[i].recv_window.base=0;
                SM[i].recv_window.window_size=10;
                SM[i].last_sent=0;
                SM[i].seq=0;
                SM[i].aseq=1;
                printf("Socket %d closed\n",i);
                break;
            }
        }
        V(mutex3);
    }
}

int main(){
    srand(time(NULL)^getpid());
    signal(SIGINT,signalHandler);
    init();
    for(int i=0;i<MAXIMUM_SOCKETS;i++){
        P(mutex1);
        SM[i].transmmition_cnt=0;
        SM[i].sender_cnt=0;
        SM[i].recv_buf.buffer_cnt=0;
        SM[i].send_buf.buffer_cnt=0;
        SM[i].send_buf.unsent_cnt=0;
        SM[i].send_buf.read_ptr=0;
        SM[i].send_buf.write_ptr=0;
        SM[i].send_buf.next_ptr=0;
        SM[i].recv_buf.read_ptr=0;
        SM[i].recv_buf.write_ptr=0;
        SM[i].send_window.base=0; 
        SM[i].send_window.next=0;
        SM[i].send_window.window_size=10;
        SM[i].recv_window.base=0;
        SM[i].recv_window.window_size=10;
        SM[i].last_sent=0;
        SM[i].seq=0;
        SM[i].aseq=1;
        SM[i].state=ISFREE;
        V(mutex1);
    }

    pthread_create(&r,NULL,receive,NULL);
    pthread_create(&s,NULL,sender,NULL);
    pthread_create(&g,NULL,garbagecollector,NULL);
    pthread_create(&c,NULL,helper,NULL);

    pthread_join(r,NULL);
    pthread_join(s,NULL);
    pthread_join(g,NULL);
    pthread_join(c,NULL);

    

    shmdt(SM);
    int key = ftok("/", 65);
    if(key == -1) {
        perror("ftok");
        exit(1);
    }
    int shmid = shmget(key, MAXIMUM_SOCKETS * sizeof(ktp_socket), 0777|IPC_EXCL);
    if(shmid == -1) {
        perror("shmget");
        exit(1);
    }

    shmctl(shmid,IPC_RMID,0);

    key = ftok("/", 66);
    if(key == -1) {
        perror("ftok");
        exit(1);
    }
    int mutex1 = semget(key, 1, 0777);
    if(mutex1 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex1,0,IPC_RMID,0);

    int mutex2 = semget(key, 1, 0777);
    if(mutex2 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex2,0,IPC_RMID,0);

    int mutex3 = semget(key, 1, 0777);
    if(mutex3 == -1) {
        perror("semget");
        exit(1);
    }
    semctl(mutex3,0,IPC_RMID,0);

    return 0;
}