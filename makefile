all: init library user1 user2 user3 user4

library: libksocket.a

libksocket.a: k_socket.o
	ar rcs libksocket.a k_socket.o

k_socket.o: k_socket.c k_socket.h k_socket.h
	gcc -c k_socket.c -o k_socket.o

init: initsocket.c k_socket.h
	gcc -o init initsocket.c

user1: user1.c k_socket.o
	gcc -o user1 user1.c -L. -lksocket

user2: user2.c k_socket.o
	gcc -o user2 user2.c -L. -lksocket

user3: user3.c k_socket.o
	gcc -o user3 user3.c -L. -lksocket

user4: user4.c k_socket.o
	gcc -o user4 user4.c -L. -lksocket

clean:
	rm -f *.o *.a init user1 user2 user3 user4 