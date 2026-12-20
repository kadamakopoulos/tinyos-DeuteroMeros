#include "tinyos.h"
#include "kernel_socket.h"
#include "kernel_cc.h"      
#include "kernel_pipe.h"    

//pinakas me tous listeners: se poio socket antistoixei ka8e 8yra
socket_cb* PORT_MAP[MAX_PORT + 1] = {NULL};

//forward declarations – gia na vlepei o compiler tis synartiseis prin tin socket_file_ops
int socket_read(void* socketcb_t, char* buf, unsigned int n);
int socket_write(void* socketcb_t, const char* buf, unsigned int n);
int socket_close(void* socketcb_t);

//oi file operations tou socket 
static const file_ops socket_file_ops = {
    .Open  = NULL,          //ta sockets den exoun Open
    .Read  = socket_read,   //diavasma apo peer
    .Write = socket_write,  //grafimo se peer
    .Close = socket_close   //kleisimo tou socket
};

int socket_read(void* socketcb_t, char* buf, unsigned int n)
{
    socket_cb* socket = (socket_cb*)socketcb_t;
    //elegxos an to socket einai null h oxi PEER h buf null
    if (socket == NULL || socket->type != SOCKET_PEER || buf == NULL)
        return -1;
    //an den yparxei read_pipe epistrefoume la8os
    if (socket->peer_s->read_pipe == NULL)
        return -1;
    //kaloume pipe_read gia na diavasoume apo to pipe
    return pipe_read(socket->peer_s->read_pipe, buf, n);
}

int socket_write(void* socketcb_t, const char* buf, unsigned int n)
{
    socket_cb* socket = (socket_cb*)socketcb_t;
    //elegxos gia null h lathos typo socket h null buf
    if (socket == NULL || socket->type != SOCKET_PEER || buf == NULL)
        return -1;
    //an den yparxei write_pipe epistrefoume la8os
    if (socket->peer_s->write_pipe == NULL)
        return -1;
    //kaloume pipe_write gia na grafoume sto pipe
    return pipe_write(socket->peer_s->write_pipe, buf, n);
}

int socket_close(void* socketcb_t)
{
    socket_cb* socket = (socket_cb*)socketcb_t;
    //an to socket einai null epistrefoume amesws la8os
    if (socket == NULL)
        return -1;

    //an einai listener, apodesmeuoume amesws th 8yra kai ksypname to Accept
    if (socket->type == SOCKET_LISTENER && PORT_MAP[socket->port] == socket) {
        PORT_MAP[socket->port] = NULL;
        kernel_broadcast(&socket->listener_s->req_available);
    }

    //refcount: 1 apo to FID (sys_Socket), +1 oso perimenei Accept/Connect, -1 otan teleiwsoun
    //h sto Close. free mono otan ftasei 0, gia na mhn kanoume free socket pou xrhsimopoieitai akoma
    socket->refcount--;  //meiwsh tou reference counter

    //an yparxoun akoma anafores, apla epistrefoume 0
    if (socket->refcount > 0)//an to xrhsimopoiei akoma kapoios, den to kanoume free
        return 0;

    //analoga me ton typo tou socket kanoume cleanup
    switch (socket->type) {
        case SOCKET_LISTENER:
            //apeleytherwsh mnhmhs tou listener struct
            free(socket->listener_s);
            break;

        case SOCKET_PEER:
            //kleinoume ta pipes
            if (socket->peer_s->read_pipe)
                pipe_reader_close(socket->peer_s->read_pipe);
            if (socket->peer_s->write_pipe)
                pipe_writer_close(socket->peer_s->write_pipe);
            //an yparxei peer,spasimo tou kyklou (o peer den deixnei pia se emas)
            if (socket->peer_s->peer) {
                socket->peer_s->peer->peer_s->peer = NULL;
            }
            //apeleytherwsh tou peer struct
            free(socket->peer_s);
            break;

        case SOCKET_UNBOUND:
            //apeleytherwsh tou unbound struct
            free(socket->unbound_s);
            break;

        default:
            return -1;
    }

    //teliki apeleytherwsh tou socket_cb
    free(socket);
    return 0;
}

Fid_t sys_Socket(port_t port)
{
    //elegxos an h 8yra einai ektos oriwn
    if (port > MAX_PORT || port < 0)
        return NOFILE;

    Fid_t fid;
    FCB* fcb;
    //desmeush ena FID kai FCB
    if (!FCB_reserve(1, &fid, &fcb))
        return NOFILE;

    //desmeush mnhmhs gia to socket_cb
    socket_cb* socket = (socket_cb*)xmalloc(sizeof(socket_cb));
    if (socket == NULL) {
        FCB_unreserve(1, &fid, &fcb);
        return NOFILE;
    }

    socket->refcount = 1;  //arxiki anafora apo to FID
    socket->fcb = fcb;
    socket->type = SOCKET_UNBOUND;
    socket->port = port;
    //desmeush unbound struct
    socket->unbound_s = (unbound_socket*)xmalloc(sizeof(unbound_socket));
    if (socket->unbound_s == NULL) {
        free(socket);
        FCB_unreserve(1, &fid, &fcb);
        return NOFILE;
    }

    //syndesh tou FCB me to socket
    fcb->streamfunc = (file_ops*)&socket_file_ops;   //cast gia na fygei to const
    fcb->streamobj = socket;

    return fid;
}

int sys_Listen(Fid_t sock)
{
    //pairnoume to FCB tou socket
    FCB* fcb = get_fcb(sock);
    if (fcb == NULL || fcb->streamfunc != &socket_file_ops)
        return -1;

    socket_cb* socket = (socket_cb*)fcb->streamobj;
    //elegxoi gia swsto typo kai 8yra
    if (socket == NULL || socket->type != SOCKET_UNBOUND || socket->port == NOPORT)
        return -1;

    //an h 8yra einai hdh desmevmeni
    if (PORT_MAP[socket->port] != NULL)
        return -1;

    //desmeush listener struct
    listener_socket* ls = (listener_socket*)xmalloc(sizeof(listener_socket));
    if (ls == NULL)
        return -1;

    //arxikopoihsh ouras kai CV
    rlnode_init(&ls->queue, NULL);
    ls->req_available = COND_INIT;

    //apeleytherwsh unbound (den xreiazetai pia)
    free(socket->unbound_s);
    socket->listener_s = ls;
    socket->type = SOCKET_LISTENER;
    //kataxwrhsh ston pinaka thyrwn
    PORT_MAP[socket->port] = socket;

    return 0;
}

Fid_t sys_Accept(Fid_t lsock)
{
    FCB* fcb = get_fcb(lsock);
    if (fcb == NULL || fcb->streamfunc != &socket_file_ops)
        return NOFILE;

    socket_cb* listener = (socket_cb*)fcb->streamobj;
    if (listener == NULL || listener->type != SOCKET_LISTENER)
        return NOFILE;

    listener->refcount++;  //auksish anaforas gia to Accept

    //perimenoume na er8ei kapoio request h na kleisei o listener
    while (is_rlist_empty(&listener->listener_s->queue) && PORT_MAP[listener->port] == listener)
        kernel_wait(&listener->listener_s->req_available, SCHED_USER);

    //an o listener ekleise en tw metaksy
    if (PORT_MAP[listener->port] != listener) {
        socket_close(listener);   //meiwnei to refcount kai kanei free an htan h teleytaia anafora
        return NOFILE;
    }

    //dhmiourgoume neo socket gia ton server
    Fid_t server_fid = sys_Socket(listener->port);
    if (server_fid == NOFILE) {
        listener->refcount--;//apotyxia, afhnoume thn anafora tou Accept
        return NOFILE;
    }

    //pairnoume to prwto request apo thn oura
    rlnode* req_node = rlist_pop_front(&listener->listener_s->queue);
    connection_request* request = req_node->obj;   //to payload tou node
    socket_cb* client = request->peer;
    socket_cb* server = get_fcb(server_fid)->streamobj;

    //dhmiourgia twn dyo pipes: pipe_init(reader, writer)
    pipe_cb* write_to_client = pipe_init(client->fcb, server->fcb);  //server grafei -> client diavazei
    pipe_cb* write_to_server = pipe_init(server->fcb, client->fcb);  //client grafei -> server diavazei

    //ry8mish tou server peer
    free(server->unbound_s);
    server->peer_s = (peer_socket*)xmalloc(sizeof(peer_socket));
    server->peer_s->peer = client;
    server->peer_s->read_pipe = write_to_server;
    server->peer_s->write_pipe = write_to_client;
    server->type = SOCKET_PEER;

    //ry8mish tou client peer
    free(client->unbound_s);
    client->peer_s = (peer_socket*)xmalloc(sizeof(peer_socket));
    client->peer_s->peer = server;
    client->peer_s->read_pipe = write_to_client;
    client->peer_s->write_pipe = write_to_server;
    client->type = SOCKET_PEER;

    //MONO afou ola einai etoima, ksypname to Connect(to Connect kanei free to request)
    request->admitted = 1;
    kernel_signal(&request->connected_cv);

    listener->refcount--;//to Accept teleiwse, afhnoume thn anafora tou
    return server_fid;
}

int sys_Connect(Fid_t sock, port_t port, timeout_t timeout)
{
    FCB* fcb = get_fcb(sock);
    if (fcb == NULL || fcb->streamfunc != &socket_file_ops || port <= NOPORT || port > MAX_PORT)   //elegxos oriwn ths 8yras
        return -1;

    socket_cb* socket = (socket_cb*)fcb->streamobj;
    if (socket == NULL || socket->type != SOCKET_UNBOUND)
        return -1;

    socket_cb* listener = PORT_MAP[port];
    if (listener == NULL || listener->type != SOCKET_LISTENER)
        return -1;

    socket->refcount++;  //auksish anaforas enw perimenoume

    //desmeush connection_request
    connection_request* cr = (connection_request*)xmalloc(sizeof(connection_request));
    if (cr == NULL) {
        socket->refcount--;//apotyxia, afhnoume thn anafora tou Connect
        return -1;
    }

    cr->admitted = 0;
    cr->connected_cv = COND_INIT;
    rlnode_init(&cr->queue_node, cr);
    cr->peer = socket;

    //to Connect bazei to request sthn oura tou listener kai kanei broadcast sto req_available
    //gia na ksypnhsei to Accept
    
    //prosthesh sthn oura tou listener
    rlist_push_back(&listener->listener_s->queue, &cr->queue_node);
    kernel_broadcast(&listener->listener_s->req_available);  //ksypnoume to Accept
    
    //timeout: perimenoume sto connected_cv to poly timeout. an liksei xwris na ginei admitted,
    //bgazoume to request apo thn oura (rlist_remove), to kanoume free kai epistrefoume -1
    
    //perimenoume na ginei accept (me timeout)
    kernel_timedwait(&cr->connected_cv, SCHED_PIPE, timeout);

    //an den egine admitted (timeout), apotyxia
    if (cr->admitted == 0) {
        //an apotyxei h den ginei accept, afairoume to request
        rlist_remove(&cr->queue_node);
        free(cr);
        socket->refcount--;//timeout, afhnoume thn anafora tou Connect
        return -1;
    }

    free(cr);
    socket->refcount--;//to Connect petyxe, afhnoume thn anafora tou
    return 0;
}

//ShutDown: READ -> pipe_reader_close sto read_pipe (o allos pairnei -1 an grapsei),
//WRITE -> pipe_writer_close sto write_pipe (o allos pairnei EOF otan diavasei),
//BOTH -> kai ta dyo. meta bazoume NULL ton deikth gia na mhn ksanakleisei sto Close
int sys_ShutDown(Fid_t sock, shutdown_mode how)
{
    FCB* fcb = get_fcb(sock);
    if (fcb == NULL || fcb->streamfunc != &socket_file_ops)
        return -1;

    socket_cb* socket = (socket_cb*)fcb->streamobj;
    if (socket == NULL || socket->type != SOCKET_PEER)
        return -1;

    //analoga me to mode kleinoume ta pipes
    switch (how) {
        case SHUTDOWN_READ:
            if (socket->peer_s->read_pipe)
                pipe_reader_close(socket->peer_s->read_pipe);
            socket->peer_s->read_pipe = NULL;    //gia na mhn ksanakleisei sto Close
            break;
        case SHUTDOWN_WRITE:
            if (socket->peer_s->write_pipe)
                pipe_writer_close(socket->peer_s->write_pipe);
            socket->peer_s->write_pipe = NULL;   //gia na mhn ksanakleisei sto Close
            break;
        case SHUTDOWN_BOTH:
            if (socket->peer_s->read_pipe)
                pipe_reader_close(socket->peer_s->read_pipe);
            if (socket->peer_s->write_pipe)
                pipe_writer_close(socket->peer_s->write_pipe);
            socket->peer_s->read_pipe = NULL;    //gia na mhn ksanakleisoun sto Close
            socket->peer_s->write_pipe = NULL;
            break;
        default:
            return -1;
    }
    return 0;
}
