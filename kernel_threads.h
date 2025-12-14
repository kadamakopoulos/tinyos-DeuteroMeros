#ifndef __KERNEL_THREADS_H
#define __KERNEL_THREADS_H

#include "util.h"
#include "tinyos.h"
#include "kernel_proc.h"
#include "kernel_sched.h"

typedef struct Process_Thread_Control_Block PTCB;

void start_threads();

PTCB*aquire();

PTCB*initialize_PTCB(PTCB*ptcb,Task task,int argl,void* args);


#endif
 