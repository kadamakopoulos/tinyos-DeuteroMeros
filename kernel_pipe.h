#ifndef KERNEL_PIPE_H
#define KERNEL_PIPE_H

#include "tinyos.h"
#include "kernel_streams.h"   //gia FCB, Fid_t, file_ops ktl.
#include "kernel_sched.h"     //gia CondVar, kernel_wait, kernel_broadcast

#define PIPE_BUFFER_SIZE 4096   //mege8os tou buffer tou pipe

//pipe control block-h domh pou krataei thn katastash tou pipe 
typedef struct pipe_control_block {
    char    buffer[PIPE_BUFFER_SIZE];  //kykliko buffer gia ta dedomena
    size_t  r_pos;                     //8esh anagnwshs
    size_t  w_pos;                     //8esh eggrafhs
    FCB*    r;                         //to FCB tou reader
    FCB*    w;                         //to FCB tou writer
    CondVar has_data;                  //CV: yparxoun dedomena gia diavasma
    CondVar has_space;                 //CV: yparxei xwros gia grafimo
} pipe_cb;

//typedef pipe_cb* pipe_t;   //tupos pou xrhsimopoiei h sys_Pipe

// file_ops gia ta dyo akra tou pipe *
//extern const file_ops pipe_reader_ops;  //gia to read akro
//extern const file_ops pipe_writer_ops;  //gia to write akro

/* synartiseis tou pipe subsystem */
//int sys_Pipe(pipe_t* pipe);                     //i syscall Pipe

pipe_cb* pipe_init(FCB* reader_fcb, FCB* writer_fcb);  //dimiourgia pipe_cb (xrhsimopoieitai apo sockets)

int pipe_read(void* pipecb_t, char* buf, unsigned int n);       //diavasma apo pipe
int pipe_write(void* pipecb_t, const char* buf, unsigned int n); //grafimo sto pipe
int pipe_reader_close(void* _pipecb);                           //kleisimo reader akrou
int pipe_writer_close(void* _pipecb);                           //kleisimo writer akrou

#endif /* KERNEL_PIPE_H */