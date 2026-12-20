#ifndef KERNEL_SOCKET_H
#define KERNEL_SOCKET_H

#include "tinyos.h"
#include "kernel_pipe.h"    //gia pipe_cb, pipe_init, pipe_reader_close ktl.
#include "kernel_sched.h"   //gia CondVar, rlnode ktl.

//typoi socket
typedef enum {
    SOCKET_UNBOUND,   //mono dhmiourgi8ike me Socket()
    SOCKET_LISTENER,  //meta to Listen()
    SOCKET_PEER       //meta epityxes Accept/Connect
} socket_type;

//forward declarations twn domwn
typedef struct socket_cb socket_cb;
typedef struct unbound_socket unbound_socket;
typedef struct listener_socket listener_socket;
typedef struct peer_socket peer_socket;
typedef struct connection_request connection_request;

//unbound socket
struct unbound_socket {//Στον κώδικα σου χρησιμοποιείς μόνο το struct για να δεσμεύσεις μνήμη.
    //Αν δεν βάζεις κάποιο πεδίο μέσα, μπορεί να μείνει άδειο.
    char dummy;  //gia na mh einai adeio to struct (proairetiko)
};

//listener socket
struct listener_socket {
    rlnode queue;           //oura connection requests
    CondVar req_available;  //CV gia to Accept()
};

//peer socket
struct peer_socket {
    socket_cb* peer;        //pointer sto allo akro
    pipe_cb* read_pipe;     //pipe apo to opoio diavazoume
    pipe_cb* write_pipe;    //pipe sto opoio grafoume
};

//to connection_request to ftiaxnei to Connect kai to pairnei to Accept:
//admitted (an egine dekto), connected_cv (ekei perimenei to Connect),
//queue_node (komvos sthn oura tou listener), peer (to socket tou client)
struct connection_request {
    char admitted;          //1 otan ginei accept
    CondVar connected_cv;   //CV pou perimenei to Connect()
    rlnode queue_node;      //komvos gia thn oura tou listener
    socket_cb* peer;        //to socket tou client
};

//kyrio socket control block
struct socket_cb {
    uint refcount;          //posoi xrhsimopoioun to socket(to FID+osa Accept/Connect perimenoun)
    FCB* fcb;               //to FCB tou FID
    socket_type type;       //UNBOUND / LISTENER / PEER
    port_t port;            //h 8yra
    union {
        unbound_socket* unbound_s;
        listener_socket* listener_s;
        peer_socket* peer_s;
    };
};

//pinakas 8yrwn (orizetai sto .c)
extern socket_cb* PORT_MAP[MAX_PORT + 1];

//syscalls
Fid_t sys_Socket(port_t port);
int sys_Listen(Fid_t sock);
Fid_t sys_Accept(Fid_t lsock);
int sys_Connect(Fid_t sock, port_t port, timeout_t timeout);
int sys_ShutDown(Fid_t sock, shutdown_mode how);

#endif /* KERNEL_SOCKET_H */
