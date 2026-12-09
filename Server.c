#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#endif
#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include "Database.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <stdatomic.h>
#include <time.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_CLIENTS 32
#define MAX_LINE 1024
#define IDLE_SECONDS 300
#define POLL_MS 200
/* Writer-preference gate. All access to the committed file is protected;
 * the only writer holds the gate across its explicit transaction. */
static pthread_mutex_t gate = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t changed = PTHREAD_COND_INITIALIZER;
static unsigned readers, waiting_writers, peak_readers;
static bool writing;
static uint64_t generation, read_acquires, write_acquires;
static pthread_mutex_t clients_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t clients_changed = PTHREAD_COND_INITIALIZER;
static int clients[MAX_CLIENTS];
static unsigned active_clients;
static Table *writer;
static atomic_bool stopping = false;
static sigset_t stop_signals;
static bool is_stopping(void) { return atomic_load(&stopping); }

static void check(int error) { if (error) db_error("Thread synchronization failed."); }
static bool acquire_read(void) {
    check(pthread_mutex_lock(&gate));
    while (!is_stopping() && (writing || waiting_writers)) check(pthread_cond_wait(&changed, &gate));
    if (is_stopping()) { check(pthread_mutex_unlock(&gate)); return false; }
    ++readers; ++read_acquires;
    if (readers > peak_readers) peak_readers = readers;
    check(pthread_mutex_unlock(&gate));
    return true;
}
static void release_read(void) {
    check(pthread_mutex_lock(&gate));
    --readers;
    if (!readers) check(pthread_cond_broadcast(&changed));
    check(pthread_mutex_unlock(&gate));
}
static bool acquire_write(void) {
    check(pthread_mutex_lock(&gate));
    ++waiting_writers;
    while (!is_stopping() && (writing || readers)) check(pthread_cond_wait(&changed, &gate));
    --waiting_writers;
    if (is_stopping()) { check(pthread_mutex_unlock(&gate)); return false; }
    writing = true; ++write_acquires;
    check(pthread_mutex_unlock(&gate));
    return true;
}
static void release_write(void) {
    check(pthread_mutex_lock(&gate));
    ++generation; /* conservatively invalidate readers after every exclusive section */
    writing = false;
    check(pthread_cond_broadcast(&changed));
    check(pthread_mutex_unlock(&gate));
}
static void server_stats(FILE *out) {
    check(pthread_mutex_lock(&gate));
    fprintf(out,"Active readers: %u\nPeak concurrent readers: %u\nWriter active: %s\nWaiting writers: %u\nRead acquisitions: %" PRIu64 "\nWrite acquisitions: %" PRIu64 "\nGeneration: %" PRIu64 "\n", readers, peak_readers, writing?"yes":"no", waiting_writers, read_acquires, write_acquires, generation);
    check(pthread_mutex_unlock(&gate));
    check(pthread_mutex_lock(&clients_lock));
    fprintf(out,"Connected clients: %u\nClient limit: %d\nReader cache frames/client: %u\n", active_clients, MAX_CLIENTS, MIN_CACHE_PAGES);
    check(pthread_mutex_unlock(&clients_lock));
}

typedef enum { IDLE, READING, WRITING } Mode;
typedef struct { Mode mode; Table *reader; uint64_t epoch; } Session;
static Table *reader_view(Session *s) {
    if (!s->reader || s->epoch != generation) {
        if (s->reader) db_close(s->reader);
        s->reader = db_reader_open(writer);
        s->epoch = generation;
    }
    return s->reader;
}
static void end_session(Session *s) {
    if (s->mode == WRITING) {
        if (writer->pager->txn_active) txn_rollback(writer->pager);
        release_write();
    } else if (s->mode == READING) release_read();
    s->mode = IDLE;
    if (s->reader) { db_close(s->reader); s->reader = NULL; }
}
static bool read_command(const char *line) {
    return (!strncmp(line,"select",6) && (line[6]=='\0' || line[6]==' ' || line[6]=='\t')) ||
           !strcmp(line,".check") || !strcmp(line,".btree") || !strcmp(line,".stats");
}
static bool command(Session *s, char *line, FILE *out) {
    if (!*line) return true;
    if (!strcmp(line,".exit")) return false;
    if (!strcmp(line,".serverstats")) { server_stats(out); return true; }
    if (!strcasecmp(line,"begin read only")) {
        if (s->mode != IDLE) fputs("Transaction already active.\n",out);
        else { if (!acquire_read()) return false; s->mode=READING; (void)reader_view(s); fputs("Read-only transaction started.\n",out); }
        return true;
    }
    if (!strcasecmp(line,"begin") || !strcasecmp(line,"begin transaction")) {
        if (s->mode != IDLE) fputs("Transaction already active.\n",out);
        else { if (!acquire_write()) return false; txn_begin(writer->pager); s->mode=WRITING; fputs("Transaction started.\n",out); }
        return true;
    }
    bool commit = !strcasecmp(line,"commit"), rollback = !strcasecmp(line,"rollback");
    if (commit || rollback) {
        if (s->mode == IDLE) fputs("No active transaction.\n",out);
        else if (s->mode == READING) { release_read(); s->mode=IDLE; fputs(commit?"Committed.\n":"Rolled back.\n",out); }
        else { if (commit) txn_commit(writer->pager); else txn_rollback(writer->pager); release_write(); s->mode=IDLE; fputs(commit?"Committed.\n":"Rolled back.\n",out); }
        return true;
    }
    if (s->mode == WRITING) return db_command(writer,line,out);
    if (s->mode == READING) {
        if (!read_command(line)) fputs("Read-only transaction; command rejected.\n",out);
        else db_command(reader_view(s),line,out);
        return true;
    }
    if (read_command(line)) {
        if (!acquire_read()) return false;
        db_command(reader_view(s),line,out); release_read();
    } else {
        if (!acquire_write()) return false;
        db_command(writer,line,out); release_write();
    }
    return true;
}
/* Socket output is length-framed, not sentinel-delimited. Spool the result
 * before sending so a slow client does not hold an autocommit query lock. */
/* Nonblocking sockets periodically observe the shutdown flag. */
static bool nonblocking(int fd) {
    int flags=fcntl(fd,F_GETFL,0);
    return flags>=0 && fcntl(fd,F_SETFL,flags|O_NONBLOCK)>=0;
}
static bool wait_socket(int fd, short events) {
    struct timespec start, now;
    if(clock_gettime(CLOCK_MONOTONIC,&start)<0) return false;
    while(!is_stopping()) {
        struct pollfd pfd={.fd=fd,.events=events};
        int n=poll(&pfd,1,POLL_MS);
        if(n<0 && errno!=EINTR) return false;
        if(n>0) return !is_stopping() && (pfd.revents & events)!=0;
        if(clock_gettime(CLOCK_MONOTONIC,&now)<0) return false;
        if(now.tv_sec-start.tv_sec>=IDLE_SECONDS) return false;
    }
    return false;
}
static bool send_all(int fd, const void *buf, size_t len) {
    const unsigned char *p=buf;
    while (len) {
        if(is_stopping()) return false;
        ssize_t n=send(fd,p,len,0);
        if(n<0 && errno==EINTR) continue;
        if(n<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) {
            if(!wait_socket(fd,POLLOUT)) return false;
            continue;
        }
        if(n<=0) return false;
        p+=n; len-=(size_t)n;
    }
    return true;
}
static bool send_response(int fd, FILE *out) {
    if (fflush(out) || ferror(out)) return false;
    off_t n=ftello(out);
    if(n<0 || fseeko(out,0,SEEK_SET)) return false;
    char hdr[64]; int h=snprintf(hdr,sizeof hdr,"OK %" PRIuMAX "\n",(uintmax_t)n);
    if(h<0 || (size_t)h>=sizeof hdr || !send_all(fd,hdr,(size_t)h)) return false;
    unsigned char buf[8192];
    while(n>0) {
        size_t want=(uintmax_t)n>sizeof buf?sizeof buf:(size_t)n;
        size_t got=fread(buf,1,want,out);
        if(got!=want || !send_all(fd,buf,got)) return false;
        n-=(off_t)got;
    }
    return true;
}
/* Bounded line reader, supports fragmented and pipelined TCP messages. */
typedef struct { unsigned char buf[4096]; size_t at, used; } Input;
static int read_line(int fd, Input *in, char *line) {
    size_t len=0;
    for (;;) {
        if(is_stopping()) return 0;
        if(in->at==in->used) {
            ssize_t n=recv(fd,in->buf,sizeof in->buf,0);
            if(n<0 && errno==EINTR) continue;
            if(n<0 && (errno==EAGAIN || errno==EWOULDBLOCK)) {
                if(!wait_socket(fd,POLLIN)) return 0;
                continue;
            }
            if(n<=0) return 0;
            in->at=0; in->used=(size_t)n;
        }
        unsigned char c=in->buf[in->at++];
        if(c=='\n') { line[len]='\0'; return 1; }
        if(!c || len==MAX_LINE) return -1; /* close rather than drain oversized input */
        line[len++]=(char)c;
    }
}
static void *serve_client(void *arg) {
    size_t slot=(size_t)(uintptr_t)arg;
    check(pthread_mutex_lock(&clients_lock)); int fd=clients[slot]; check(pthread_mutex_unlock(&clients_lock));
    int one=1;
    Session s={0}; Input in={0}; char line[MAX_LINE+1];
    if(!nonblocking(fd) || setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&one,sizeof one)<0) goto done;
    for (;;) {
        int status=read_line(fd,&in,line);
        if(status==0) break;
        if(status<0) { const char msg[]="OK 13\nSyntax error\n"; (void)send_all(fd,msg,sizeof msg-1); break; }
        char *p=line+strspn(line," \t\r"); size_t len=strlen(p);
        while(len && strchr(" \t\r",p[len-1])) p[--len]='\0';
        FILE *out=tmpfile(); if(!out) break;
        bool keep=command(&s,p,out);
        if(!keep) end_session(&s);
        bool sent=send_response(fd,out); fclose(out);
        if(!keep || !sent) break;
    }
done:
    end_session(&s);
    check(pthread_mutex_lock(&clients_lock));
    close(fd); clients[slot]=-1; --active_clients;
    check(pthread_cond_signal(&clients_changed)); check(pthread_mutex_unlock(&clients_lock));
    return NULL;
}
static void *wait_for_stop(void *unused) {
    (void)unused;
    int sig;
    check(sigwait(&stop_signals,&sig));
    atomic_store(&stopping,true);
    check(pthread_mutex_lock(&gate));
    check(pthread_cond_broadcast(&changed));
    check(pthread_mutex_unlock(&gate));
    return NULL;
}
int main(int argc,char **argv) {
    if(argc!=3) { fprintf(stderr,"Usage: %s <database-file> <port (0-65535)>\n",argv[0]); return EXIT_FAILURE; }
    char *end; errno=0; long port=strtol(argv[2],&end,10);
    if(errno || !*argv[2] || *end || port<0 || port>65535) db_error("Invalid port.");
    /* All threads inherit the blocked mask; sigwait handles termination. */
    sigemptyset(&stop_signals); sigaddset(&stop_signals,SIGINT); sigaddset(&stop_signals,SIGTERM);
    check(pthread_sigmask(SIG_BLOCK,&stop_signals,NULL));
    if(signal(SIGPIPE,SIG_IGN)==SIG_ERR) db_error("Signal setup failed.");
    for(size_t i=0;i<MAX_CLIENTS;i++) clients[i]=-1;
    int listener=socket(AF_INET,SOCK_STREAM,0); if(listener<0) db_error("Socket creation failed.");
    int one=1; if(setsockopt(listener,SOL_SOCKET,SO_REUSEADDR,&one,sizeof one)<0) db_error("Socket setup failed.");
    struct sockaddr_in addr={0}; addr.sin_family=AF_INET; addr.sin_addr.s_addr=htonl(INADDR_LOOPBACK); addr.sin_port=htons((uint16_t)port);
    if(bind(listener,(struct sockaddr*)&addr,sizeof addr)<0 || listen(listener,MAX_CLIENTS)<0) db_error("Unable to bind/listen on loopback port.");
    socklen_t alen=sizeof addr; if(getsockname(listener,(struct sockaddr*)&addr,&alen)<0) db_error("Unable to get listening port.");
    writer=db_open(argv[1]);
    if(!nonblocking(listener)) db_error("Unable to make listener nonblocking.");
    pthread_t signal_thread;
    check(pthread_create(&signal_thread,NULL,wait_for_stop,NULL));
    printf("READY %u\n",(unsigned)ntohs(addr.sin_port)); fflush(stdout);
    while(!is_stopping()) {
        struct pollfd pfd={.fd=listener,.events=POLLIN};
        int n=poll(&pfd,1,POLL_MS);
        if(is_stopping()) break;
        if(n<0 && errno==EINTR) continue;
        if(n<0) db_error("Poll failed.");
        if(!n) continue;
        if(!(pfd.revents&POLLIN)) db_error("Listener failed.");
        int fd=accept(listener,NULL,NULL);
        if(fd<0 && (errno==EINTR || errno==EAGAIN || errno==EWOULDBLOCK)) continue;
        if(fd<0) db_error("Accept failed.");
        check(pthread_mutex_lock(&clients_lock)); size_t slot=0;
        while(slot<MAX_CLIENTS && clients[slot]>=0) ++slot;
        if(slot==MAX_CLIENTS) { check(pthread_mutex_unlock(&clients_lock)); close(fd); continue; }
        clients[slot]=fd; ++active_clients;
        pthread_t thread;
        int rc=pthread_create(&thread,NULL,serve_client,(void*)(uintptr_t)slot);
        if(rc) { close(fd); clients[slot]=-1; --active_clients; }
        else check(pthread_detach(thread));
        check(pthread_mutex_unlock(&clients_lock));
    }
    close(listener);
    check(pthread_mutex_lock(&clients_lock));
    for(size_t i=0;i<MAX_CLIENTS;i++) if(clients[i]>=0) shutdown(clients[i],SHUT_RDWR);
    while(active_clients) check(pthread_cond_wait(&clients_changed,&clients_lock));
    check(pthread_mutex_unlock(&clients_lock));
    check(pthread_join(signal_thread,NULL));
    db_close(writer);
    return EXIT_SUCCESS;
}
