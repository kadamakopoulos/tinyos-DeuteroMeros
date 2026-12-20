#include "tinyos.h"
#include "kernel_dev.h"
#include "kernel_streams.h"
#include "kernel_cc.h"
#include "kernel_sched.h"
#include "kernel_pipe.h"

//declare functions
int pipe_read(void* pipecb_t, char* buf, unsigned int n);
int pipe_write(void* pipecb_t, const char* buf, unsigned int n);
int pipe_reader_close(void* _pipecb);
int pipe_writer_close(void* _pipecb);


//file_ops gia to read akro tou pipe 
static const file_ops pipe_reader_ops = {
    .Open  = NULL,
    .Read  = pipe_read,
    .Write = NULL,         //NULL – den epitrepetai grafimo sto read akro
    .Close = pipe_reader_close
};

// file_ops gia to write akro tou pipe 
static const file_ops pipe_writer_ops = {
    .Open  = NULL,
    .Read  = NULL,         //NULL – den epitrepetai diavasma sto write akro
    .Write = pipe_write,
    .Close = pipe_writer_close
};

//kykliko buffer:ta r_pos/w_pos ginontai % PIPE_BUFFER_SIZE, opote read/write einai O(1)
//xwris metakinhsh dedomenwn (oxi memmove). mia 8esh menei panta adeia gia na
//ksexwrizoume to "adeio"(r_pos == w_pos) apo to "gemato"

//voithitiki synartisi gia ypologismo tou plh8ous twn dedomenwn sto buffer 
static size_t pipe_size(pipe_cb* pcb)
{
    //kyklikos ypologismos: (write - read + mege8os) % mege8os
    return (pcb->w_pos - pcb->r_pos + PIPE_BUFFER_SIZE) % PIPE_BUFFER_SIZE;
}

pipe_cb* pipe_init(FCB* reader_fcb, FCB* writer_fcb)
{
    pipe_cb* pcb = (pipe_cb*)xmalloc(sizeof(pipe_cb));
    pcb->r = reader_fcb;          //FCB tou reader
    pcb->w = writer_fcb;          //FCB tou writer
    pcb->r_pos = 0;
    pcb->w_pos = 0;
    pcb->has_data = COND_INIT;
    pcb->has_space = COND_INIT;
    return pcb;
}

//sys_Pipe – dhmiourgei neo pipe kai epistrefei ta dyo FID 
int sys_Pipe(pipe_t* pipe)
{
    Fid_t fid[2];
    FCB* fcb[2];

    //desmeush 2 FID kai antistoixwn FCB
    if (!FCB_reserve(2, fid, fcb))
        return -1;

    //desmeush mnhmhs gia to pipe control block
    pipe_cb* pcb = (pipe_cb*)xmalloc(sizeof(pipe_cb));
    if (pcb == NULL) {
        FCB_unreserve(2, fid, fcb);
        return -1;
    }

    //arxikopoihsh tou pipe_cb
    pcb->r_pos = 0;
    pcb->w_pos = 0;
    pcb->r = fcb[0];     //to prwto FCB einai o reader
    pcb->w = fcb[1];     //to deytero einai o writer
    pcb->has_data = COND_INIT;
    pcb->has_space = COND_INIT;

    //syndesh twn FCB me to pipe
    fcb[0]->streamobj = pcb;
    fcb[1]->streamobj = pcb;

    fcb[0]->streamfunc = (file_ops*)&pipe_reader_ops;
    fcb[1]->streamfunc = (file_ops*)&pipe_writer_ops;

    //epistrofh twn FID ston xrhsth
    pipe->read  = fid[0];
    pipe->write = fid[1];

    return 0;
}


//race conditions: ola ta system calls trexoun me to kernel lock (kernel_lock/kernel_unlock
//sto kernel_sys.c), opote den xreiazomaste diko mas spinlock. to kernel_wait afhnei to lock
//oso koimatai to nhma kai to ksanapairnei otan ksypnhsei

//grafimo sto pipe 
int pipe_write(void* pipecb_t, const char* buf, unsigned int n)
{
    pipe_cb* pcb = (pipe_cb*)pipecb_t;

    //an to write akro exei kleisei h to read akro kai den yparxoun dedomena
    if (pcb->w == NULL || pcb->r == NULL)
        return -1;

    int written = 0;

    while (written < n) {
        //blocking write: oso to buffer einai gemato KAI o reader zei, koimomaste sto has_space.
        //an o reader kleisei, to broadcast tou pipe_reader_close mas ksypnaei kai bgainoume
        
        //perimene xwro(h kleisimo tou reader)
        while (pipe_size(pcb) == PIPE_BUFFER_SIZE - 1 && pcb->r != NULL) {
            kernel_broadcast(&pcb->has_data);   //ksypna readers gia na adeiasoun xwro
            kernel_wait(&pcb->has_space, SCHED_PIPE);
        }

        //an o reader ekleise, termatizoume
        if (pcb->r == NULL)
            break;

        //upologismos xwrou pou mporoume na grafoume twra
        size_t available = PIPE_BUFFER_SIZE - 1 - pipe_size(pcb);
        size_t to_write = n - written;
        if (to_write > available)
            to_write = available;

        //grafimo byte-byte sto buffer
        for (size_t i = 0; i < to_write; i++) {
            pcb->buffer[pcb->w_pos] = buf[written + i];
            pcb->w_pos = (pcb->w_pos + 1) % PIPE_BUFFER_SIZE;
        }

        written += to_write;

        //ksypnoume tous readers
        kernel_broadcast(&pcb->has_data);
    }

    return written;
}

//diavasma apo to pipe 
int pipe_read(void* pipecb_t, char* buf, unsigned int n)
{
    pipe_cb* pcb = (pipe_cb*)pipecb_t;

    //an o reader exei kleisei
    if (pcb->r == NULL)
        return -1;

    int read_bytes = 0;

    while (read_bytes < n) {
        //blocking read:oso to buffer einai adeio KAI o writer zei, koimomaste sto has_data.
        //while kai oxi if, gia na ksanaelegksoume th synthhkh otan ksypnhsoume
        
        //perimene dedomena(h kleisimo tou writer)
        while (pipe_size(pcb) == 0 && pcb->w != NULL) {
            kernel_broadcast(&pcb->has_space);  //ksypna writers
            kernel_wait(&pcb->has_data, SCHED_PIPE);
        }

        //an den yparxoun dedomena kai o writer ekleise → EOF
        if (pipe_size(pcb) == 0)
            break;

        //upologismos dedomenwn pou mporoume na diavasoume
        size_t available = pipe_size(pcb);
        size_t to_read = n - read_bytes;
        if (to_read > available)
            to_read = available;

        //diavasma byte-byte apo to buffer
        for (size_t i = 0; i < to_read; i++) {
            buf[read_bytes + i] = pcb->buffer[pcb->r_pos];
            pcb->r_pos = (pcb->r_pos + 1) % PIPE_BUFFER_SIZE;
        }

        read_bytes += to_read;

        //ksypnoume tous writers
        kernel_broadcast(&pcb->has_space);
    }

    return read_bytes;
}

//kleisimo tou writer:w=NULL kai broadcast sto has_data, wste o reader na ksypnhsei.
//o reader diavazei ta ypoloipa dedomena kai meta pairnei 0(EOF).

//to pipe_cb ginetai free mono otan kleisoun kai ta dyo akra(r==NULL kai w==NULL)
int pipe_writer_close(void* _pipecb)
{
    pipe_cb* pcb = (pipe_cb*)_pipecb;
    if (pcb == NULL)
        return -1;

    pcb->w = NULL;

    //ksypnoume tous readers-mporoun na diavasoun ta ypoloiopa dedomena
    kernel_broadcast(&pcb->has_data);

    //an kai ta dyo akra kleisane, apeleytherwnoume to pipe_cb
    if (pcb->r == NULL) {
        free(pcb);
    }

    return 0;
}


//kleisimo tou reader:r=NULL kai broadcast sto has_space,
//wste osoi writers perimenoun xwro na ksypnhsoun, na doun r==NULL kai na epistrepsoun -1
int pipe_reader_close(void* _pipecb)
{
    pipe_cb* pcb = (pipe_cb*)_pipecb;
    if (pcb == NULL)
        return -1;

    pcb->r = NULL;

    //ksypnoume tous writers – den yparxei pia reader
    kernel_broadcast(&pcb->has_space);

    //an kai ta dyo akra kleisane, apeleytherwnoume to pipe_cb
    if (pcb->w == NULL) {
        free(pcb);
    }

    return 0;
}


