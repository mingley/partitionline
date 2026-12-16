#include <stdatomic.h>
#include <stddef.h>
#include <stdio.h>
#define LIMIT 16384
static _Atomic size_t alloc[LIMIT],all,requested;
void *__real_malloc(size_t);
void *__wrap_malloc(size_t size) {
    if(size<LIMIT) atomic_fetch_add_explicit(&alloc[size],1,memory_order_relaxed);
    atomic_fetch_add_explicit(&all,1,memory_order_relaxed);
    atomic_fetch_add_explicit(&requested,size,memory_order_relaxed);
    return __real_malloc(size);
}
__attribute__((destructor)) static void finish(void) {
    fprintf(stderr,"total %zu %zu\n", (size_t)all, (size_t)requested);
    for(size_t i=0;i<LIMIT;++i) if(alloc[i]) fprintf(stderr,"%zu %zu\n",i,(size_t)alloc[i]);
}
