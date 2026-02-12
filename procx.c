/*
 Bu program Linux ortamında çalışan, kullanıcıların programları arka planda
 yönetmesine olanak sağlayan nohup benzeri bir süreç yönetim sistemidir.
 Birden fazla terminal oturumundan erişilebilir ve tüm instance'lar
 birbirleriyle senkronize çalışır.
*/

#define _POSIX_C_SOURCE 200809L
#define _DEFAULT_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <semaphore.h>
#include <signal.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>
#include <sys/msg.h>
#include <sys/ipc.h>

// Maksimum process sayısı
#define MAX_PROCESSES 50
#define COMMAND_SIZE 256

// ANSI Renk Kodları
#define RED     "\033[38;5;196m"
#define MAGENTA "\033[38;5;199m"
#define PURPLE  "\033[38;5;135m"
#define PINK    "\033[38;5;213m"
#define CYAN    "\033[38;5;51m"
#define RESET   "\033[0m"

/*
 * print_banner - ASCII Art Banner Fonksiyonu
 * ------------------------------------------
 * Program başlatıldığında gradient renkli PROCX
 * banner'ını ekrana yazdırır.
 */
void print_banner(void) {
    printf("\n");
    printf(RED "    ██████╗ " MAGENTA "██████╗  " PURPLE "██████╗  " PINK "██████╗" CYAN "██╗  ██╗" RESET "\n");
    printf(RED "    ██╔══██╗" MAGENTA "██╔══██╗" PURPLE "██╔═══██╗" PINK "██╔════╝" CYAN "╚██╗██╔╝" RESET "\n");
    printf(RED "    ██████╔╝" MAGENTA "██████╔╝" PURPLE "██║   ██║" PINK "██║      " CYAN "╚███╔╝ " RESET "\n");
    printf(RED "    ██╔═══╝ " MAGENTA "██╔══██╗" PURPLE "██║   ██║" PINK "██║      " CYAN "██╔██╗ " RESET "\n");
    printf(RED "    ██║     " MAGENTA "██║  ██║" PURPLE "╚██████╔╝" PINK "╚██████╗" CYAN "██╔╝ ██╗" RESET "\n");
    printf(RED "    ╚═╝     " MAGENTA "╚═╝  ╚═╝" PURPLE " ╚═════╝ " PINK " ╚═════╝" CYAN "╚═╝  ╚═╝" RESET "\n");
    printf("                      " CYAN "[ v1.0 ]" RESET "\n");
    printf("\n");
    printf("      " PINK "[1]" RESET " Yeni Program Çalıştır\n");
    printf("      " PINK "[2]" RESET " Çalışan Programları Listele\n");
    printf("      " PINK "[3]" RESET " Program Sonlandır\n");
    printf("      " PINK "[0]" RESET " Çıkış\n");
    printf("\n");
}

// Process modları
typedef enum {
    MODE_ATTACHED = 0,   // Terminal kapanınca sonlanır
    MODE_DETACHED = 1    // Terminal kapansa bile çalışır
} ProcessMode;

// Process durumları
typedef enum {
    STATUS_RUNNING = 0,
    STATUS_TERMINATED = 1
} ProcessStatus;

// IPC komutları
typedef enum {
    CMD_START = 1,
    CMD_TERMINATE = 2
} IPCCommand;

// Process veri yapısı
typedef struct {
    pid_t pid;              // Process ID
    pid_t owner_pid;        // Başlatan instance'ın PID'si
    char command[COMMAND_SIZE];
    ProcessMode mode;       // Attached (0) veya Detached (1)
    ProcessStatus status;   // Running (0) veya Terminated (1)
    time_t start_time;      // Başlangıç zamanı
    int is_active;          // Aktif mi? 1: Evet, 0: Hayır
} ProcessInfo;

// Paylaşılan bellek yapısı
typedef struct {
    ProcessInfo processes[MAX_PROCESSES];
    int process_count;
} SharedData;

// Mesaj yapısı (Message Queue için)
typedef struct {
    long msg_type;          // Mesaj tipi (her zaman 1)
    int command;            // Komut (START/TERMINATE)
    pid_t sender_pid;       // Gönderen PID
    pid_t target_pid;       // Hedef process PID
    char command_str[COMMAND_SIZE]; // Komut string
} Message;

// Global değişkenler
SharedData *shared_data = NULL;
sem_t *semaphore = NULL;
int msgq_id = -1;
pthread_t monitor_thread_id;
pthread_t ipc_thread_id;
volatile sig_atomic_t running = 1;

// Fonksiyon prototipleri
void init_ipc(void);
void cleanup_ipc(void);
void display_menu(void);
void start_process(void);
void list_processes(void);
void terminate_process(void);
void *monitor_thread_func(void *arg);
void *ipc_listener_thread_func(void *arg);
void send_ipc_message(int command, pid_t target_pid, const char *cmd_str);
void cleanup_terminated_processes(void);
void signal_handler(int signum);

/*
 * sem_lock - Semaphore Kilitleme Fonksiyonu
 * -----------------------------------------
 * Paylaşılan belleğe (shared memory) erişim sırasında race condition
 * oluşmasını önlemek için semaphore'u kilitler. Birden fazla instance
 * aynı anda shared memory'ye erişmeye çalıştığında veri tutarsızlığını engeller.
 * sem_wait() çağrısı, semaphore değeri 0 ise bekler, >0 ise 1 azaltır ve devam eder.
 */
void sem_lock(void) {
    if (sem_wait(semaphore) == -1) {
        perror("sem_wait");
    }
}

/*
 * sem_unlock - Semaphore Kilit Açma Fonksiyonu
 * --------------------------------------------
 * Kritik bölge (shared memory erişimi) tamamlandıktan sonra semaphore'u serbest bırakır.
 * sem_post() çağrısı semaphore değerini 1 artırır ve bekleyen diğer process'lerin
 * devam etmesine izin verir.
 */
void sem_unlock(void) {
    if (sem_post(semaphore) == -1) {
        perror("sem_post");
    }
}

/*
init_ipc - IPC Kaynaklarını Başlatma Fonksiyonu
-----------------------------------------------
Üç temel IPC mekanizmasını başlatır:

1. SHARED MEMORY (Paylaşılan Bellek):
    - shm_open() ile "/procx_shm" adında POSIX shared memory oluşturur
    - ftruncate() ile bellek boyutunu SharedData struct boyutuna ayarlar
    - mmap() ile process'in adres alanına map'ler
    - Tüm instance'lar arasında process listesini paylaşmak için kullanılır
     
2. SEMAPHORE (Semafor):
    - sem_open() ile "/procx_sem" adında named semaphore oluşturur
    - Başlangıç değeri 1 (binary semaphore / mutex gibi çalışır)
    - Shared memory erişimini senkronize etmek için kullanılır
 
3. MESSAGE QUEUE (Mesaj Kuyruğu):
    - ftok() ile unique key oluşturur
    - msgget() ile System V message queue oluşturur
    - Instance'lar arası haberleşme için kullanılır (process başlatma/sonlandırma bildirimleri)
*/
void init_ipc(void) {
    // Shared Memory oluştur
    int shm_fd = shm_open("/procx_shm", O_CREAT | O_RDWR, 0666);
    if (shm_fd == -1) {
        perror("shm_open");
        exit(1);
    }
    
    if (ftruncate(shm_fd, sizeof(SharedData)) == -1) {
        perror("ftruncate");
        exit(1);
    }
    
    shared_data = mmap(NULL, sizeof(SharedData), PROT_READ | PROT_WRITE, 
                       MAP_SHARED, shm_fd, 0);
    if (shared_data == MAP_FAILED) {
        perror("mmap");
        exit(1);
    }
    
    close(shm_fd);
    
    // Semaphore oluştur
    semaphore = sem_open("/procx_sem", O_CREAT, 0666, 1);
    if (semaphore == SEM_FAILED) {
        perror("sem_open");
        exit(1);
    }
    
    // Message Queue oluştur
    key_t key = ftok("/tmp", 'P');
    if (key == -1) {
        // /tmp yoksa oluştur
        FILE *fp = fopen("/tmp/procx_mq", "w");
        if (fp) fclose(fp);
        key = ftok("/tmp/procx_mq", 'P');
    }
    
    msgq_id = msgget(key, 0666 | IPC_CREAT);
    if (msgq_id == -1) {
        perror("msgget");
        exit(1);
    }
}

/*
 * cleanup_ipc - IPC Kaynaklarını Temizleme Fonksiyonu
 * ---------------------------------------------------
 * Program sonlandırılırken IPC kaynaklarını serbest bırakır:
 * - munmap() ile shared memory mapping'i kaldırır
 * - sem_close() ile semaphore'u kapatır
 * 
 * NOT: shm_unlink() ve sem_unlink() çağrılmaz çünkü diğer instance'lar
 * hala bu kaynakları kullanıyor olabilir. Sistem kaynakları ancak tüm
 * instance'lar kapandığında veya manuel olarak (make clean-ipc) temizlenir.
 */
void cleanup_ipc(void) {
    if (shared_data != NULL) {
        munmap(shared_data, sizeof(SharedData));
    }
    
    if (semaphore != NULL && semaphore != SEM_FAILED) {
        sem_close(semaphore);
    }
}

/*
    display_menu - Menü Seçim Promptu
    ---------------------------------
    Kullanıcıdan seçim bekler. Banner zaten menü seçeneklerini içerir.
 */
void display_menu(void) {
    printf(PURPLE "    >" RESET " Seçiminiz: ");
}

/*
 * start_process - Yeni Process Başlatma Fonksiyonu
 * ------------------------------------------------
 * Kullanıcıdan komut ve mod alarak yeni bir process başlatır.
 * 
 * İŞLEM ADIMLARI:
 * 1. Kullanıcıdan çalıştırılacak komutu alır (örn: "sleep 100")
 * 2. Mod seçimi alır (0: Attached, 1: Detached)
 * 3. fork() ile child process oluşturur
 * 
 * CHILD PROCESS'TE:
 * - Detached modda: setsid() ile yeni session oluşturur (terminal'den bağımsızlaşır)
 * - Detached modda: stdin/stdout/stderr'i /dev/null'a yönlendirir
 * - strtok() ile komutu parse eder (boşluklardan ayırır)
 * - execvp() ile belirtilen programı çalıştırır
 * 
 * PARENT PROCESS'TE:
 * - Child'ın PID'sini alır
 * - Process bilgisini shared memory'ye ekler (semaphore koruması altında)
 * - Diğer instance'lara IPC mesajı gönderir
 * 
 * MODLAR:
 * - ATTACHED (0): Process, başlatan terminal kapanınca sonlanır
 * - DETACHED (1): Process, terminal kapansa bile çalışmaya devam eder (daemon-like)
 */
void start_process(void) {
    char command[COMMAND_SIZE];
    int mode;
    
    printf("Çalıştırılacak komutu girin: ");
    fflush(stdout);
    
    // Önceki newline'ı temizle
    int c;
    while ((c = getchar()) != '\n' && c != EOF);
    
    if (fgets(command, COMMAND_SIZE, stdin) == NULL) {
        printf("[ERROR] Komut okunamadı\n");
        return;
    }
    
    // Sonundaki newline'ı kaldır
    command[strcspn(command, "\n")] = 0;
    
    if (strlen(command) == 0) {
        printf("[ERROR] Boş komut\n");
        return;
    }
    
    printf("Mod seçin (0: Attached, 1: Detached): ");
    if (scanf("%d", &mode) != 1) {
        printf("[ERROR] Geçersiz mod\n");
        return;
    }
    
    if (mode != MODE_ATTACHED && mode != MODE_DETACHED) {
        printf("[ERROR] Mod 0 veya 1 olmalı\n");
        return;
    }
    
    // fork ile yeni process oluştur
    pid_t pid = fork();
    
    if (pid == -1) {
        perror("fork");
        return;
    }
    
    if (pid == 0) {
        // Child process
        
        // Detached modda yeni session oluştur
        if (mode == MODE_DETACHED) {
            if (setsid() == -1) {
                perror("setsid");
                exit(1);
            }
            
            // Standart I/O'yu /dev/null'a yönlendir
            int devnull = open("/dev/null", O_RDWR);
            if (devnull != -1) {
                dup2(devnull, STDIN_FILENO);
                dup2(devnull, STDOUT_FILENO);
                dup2(devnull, STDERR_FILENO);
                if (devnull > 2) {
                    close(devnull);
                }
            }
        }
        
        // Komutu parse et (execvp için)
        char *args[64];
        int argc = 0;
        char *token = strtok(command, " ");
        
        while (token != NULL && argc < 63) {
            args[argc++] = token;
            token = strtok(NULL, " ");
        }
        args[argc] = NULL;
        
        // Programı çalıştır
        execvp(args[0], args);
        
        // execvp başarısız olursa buraya gelir
        perror("execvp");
        exit(1);
    } else {
        // Parent process
        printf("[SUCCESS] Process başlatıldı: PID %d\n", pid);
        
        // Shared memory'ye ekle
        sem_lock();
        
        int added = 0;
        for (int i = 0; i < MAX_PROCESSES; i++) {
            if (!shared_data->processes[i].is_active) {
                shared_data->processes[i].pid = pid;
                shared_data->processes[i].owner_pid = getpid();
                strncpy(shared_data->processes[i].command, command, COMMAND_SIZE - 1);
                shared_data->processes[i].command[COMMAND_SIZE - 1] = '\0';
                shared_data->processes[i].mode = mode;
                shared_data->processes[i].status = STATUS_RUNNING;
                shared_data->processes[i].start_time = time(NULL);
                shared_data->processes[i].is_active = 1;
                shared_data->process_count++;
                added = 1;
                break;
            }
        }
        
        sem_unlock();
        
        if (!added) {
            printf("[ERROR] Process listesi dolu (max %d)\n", MAX_PROCESSES);
            kill(pid, SIGTERM);
        } else {
            // Diğer instance'lara bildir
            send_ipc_message(CMD_START, pid, command);
        }
    }
}

/*
 * list_processes - Process Listesini Gösterme Fonksiyonu
 * ------------------------------------------------------
 * Shared memory'deki tüm aktif process'leri tablo formatında listeler.
 * 
 * GÖSTERILEN BİLGİLER:
 * - PID: Process ID
 * - Command: Çalıştırılan komut (max 20 karakter)
 * - Mode: Attached veya Detached
 * - Owner: Process'i başlatan instance'ın PID'si
 * - Süre: Process'in ne kadar süredir çalıştığı (saniye)
 * 
 * Semaphore ile korunan kritik bölgede shared memory'den okuma yapar.
 * Sonunda toplam aktif process sayısını gösterir.
 */
void list_processes(void) {
    printf("\n");
    printf("╔═════════════════════════════════════════════════════════════════════════╗\n");
    printf("║                         ÇALIŞAN PROGRAMLAR                              ║\n");
    printf("╠═════════════════════════════════════════════════════════════════════════╣\n");
    printf("║ PID     │ Command              │ Mode      │ Owner   │ Süre             ║\n");
    printf("╠═════════════════════════════════════════════════════════════════════════╣\n");
    
    sem_lock();
    
    int active_count = 0;
    time_t current_time = time(NULL);
    
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (shared_data->processes[i].is_active) {
            ProcessInfo *p = &shared_data->processes[i];
            int elapsed = (int)difftime(current_time, p->start_time);
            const char *mode_str = (p->mode == MODE_ATTACHED) ? "Attached" : "Detached";
            
            printf("║ %-7d │ %-20.20s │ %-9s │ %-7d │ %ds%*s║\n", 
                   p->pid, p->command, mode_str, p->owner_pid, elapsed,
                   13 - (elapsed >= 100 ? 3 : (elapsed >= 10 ? 2 : 1)), "");
            active_count++;
        }
    }
    
    sem_unlock();
    
    printf("╚═════════════════════════════════════════════════════════════════════════╝\n");
    printf("Toplam: %d process\n", active_count);
}

/*
 * terminate_process - Process Sonlandırma Fonksiyonu
 * --------------------------------------------------
 * Kullanıcının belirttiği PID'ye sahip process'i sonlandırır.
 * 
 * İŞLEM ADIMLARI:
 * 1. Kullanıcıdan PID alır
 * 2. Process'in listede olup olmadığını kontrol eder (semaphore koruması ile)
 * 3. kill(pid, SIGTERM) ile process'e sonlanma sinyali gönderir
 * 4. Attached process'ler için zombie temizliği yapar (waitpid)
 * 5. Process'i shared memory'den siler
 * 6. Diğer instance'lara IPC mesajı ile bildirir
 * 
 * SIGTERM: Process'e düzgün kapanma şansı veren sinyal (graceful shutdown)
 */
void terminate_process(void) {
    pid_t pid;
    
    printf("Sonlandırılacak process PID: ");
    if (scanf("%d", &pid) != 1) {
        printf("[ERROR] Geçersiz PID\n");
        return;
    }
    
    // Önce process'in listede olup olmadığını kontrol et
    sem_lock();
    
    int found = 0;
    int is_attached = 0;
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (shared_data->processes[i].is_active && 
            shared_data->processes[i].pid == pid) {
            found = 1;
            is_attached = (shared_data->processes[i].mode == MODE_ATTACHED);
            break;
        }
    }
    
    sem_unlock();
    
    if (!found) {
        printf("[ERROR] Process listede bulunamadı: %d\n", pid);
        return;
    }
    
    // SIGTERM sinyali gönder
    if (kill(pid, SIGTERM) == -1) {
        if (errno == ESRCH) {
            printf("[ERROR] Process bulunamadı: %d\n", pid);
        } else {
            perror("kill");
        }
        // Process zaten ölmüş olsa bile listeden sil
    } else {
        printf("[INFO] Process %d'e SIGTERM sinyali gönderildi\n", pid);
        
        // Attached process ise zombie'yi temizle
        if (is_attached) {
            // Kısa bir süre bekle ki process sonlansın
            usleep(100000); // 100ms
            
            // Zombie'yi reap et
            int status;
            waitpid(pid, &status, WNOHANG);
        }
    }
    
    // Shared memory'den sil
    sem_lock();
    
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (shared_data->processes[i].is_active && 
            shared_data->processes[i].pid == pid) {
            shared_data->processes[i].is_active = 0;
            shared_data->processes[i].status = STATUS_TERMINATED;
            shared_data->process_count--;
            printf("[INFO] Process %d listeden silindi\n", pid);
            break;
        }
    }
    
    sem_unlock();
    
    // Diğer instance'lara bildir
    send_ipc_message(CMD_TERMINATE, pid, "");
}

/*
 * send_ipc_message - IPC Mesajı Gönderme Fonksiyonu
 * -------------------------------------------------
 * Message Queue üzerinden diğer ProcX instance'larına mesaj gönderir.
 * 
 * PARAMETRELER:
 * - command: CMD_START (1) veya CMD_TERMINATE (2)
 * - target_pid: İşlem yapılan process'in PID'si
 * - cmd_str: İlgili komut string'i (start için)
 * 
 * Mesaj yapısı Message struct'ına uygun şekilde doldurulur ve
 * msgsnd() ile kuyruğa eklenir. IPC_NOWAIT flag'i ile bloklanmadan çalışır.
 * Bu sayede bir instance process başlattığında/sonlandırdığında
 * diğer tüm instance'lar haberdar olur.
 */
void send_ipc_message(int command, pid_t target_pid, const char *cmd_str) {
    Message msg;
    msg.msg_type = 1;
    msg.command = command;
    msg.sender_pid = getpid();
    msg.target_pid = target_pid;
    
    if (cmd_str != NULL) {
        strncpy(msg.command_str, cmd_str, COMMAND_SIZE - 1);
        msg.command_str[COMMAND_SIZE - 1] = '\0';
    } else {
        msg.command_str[0] = '\0';
    }
    
    if (msgsnd(msgq_id, &msg, sizeof(Message) - sizeof(long), IPC_NOWAIT) == -1) {
        if (errno != EAGAIN) {
            perror("msgsnd");
        }
    }
}

/*
 * monitor_thread_func - Process İzleme Thread Fonksiyonu
 * ------------------------------------------------------
 * Arka planda sürekli çalışarak process durumlarını izleyen thread.
 * Her 2 saniyede bir tüm process'leri kontrol eder.
 * 
 * ATTACHED PROCESS'LER İÇİN:
 * - waitpid(WNOHANG) ile child process durumunu kontrol eder
 * - Process sonlandıysa zombie'yi temizler (reap)
 * - Sadece kendi başlattığı (owner) process'leri kontrol eder
 * 
 * DETACHED PROCESS'LER İÇİN:
 * - kill(pid, 0) ile process'in hala var olup olmadığını kontrol eder
 * - ESRCH hatası = process artık yok
 * 
 * GENEL TEMİZLİK:
 * - waitpid(-1, WNOHANG) ile tüm zombie process'leri temizler
 * 
 * Process sonlandığında:
 * - Shared memory'den siler
 * - Diğer instance'lara IPC mesajı gönderir
 */
void *monitor_thread_func(void *arg) {
    (void)arg;
    pid_t my_pid = getpid();
    
    while (running) {
        sleep(2); // Her 2 saniyede bir çalış
        
        if (!running) break;
        
        sem_lock();
        
        for (int i = 0; i < MAX_PROCESSES; i++) {
            if (shared_data->processes[i].is_active) {
                pid_t pid = shared_data->processes[i].pid;
                
                // SADECE kendi başlattığımız VE ATTACHED process'leri kontrol et
                if (shared_data->processes[i].owner_pid != my_pid) {
                    continue;
                }
                
                // ATTACHED mode process'ler için waitpid ile kontrol yap
                if (shared_data->processes[i].mode == MODE_ATTACHED) {
                    int status;
                    pid_t result = waitpid(pid, &status, WNOHANG);
                    
                    if (result == pid) {
                        // Process sonlanmış - zombie temizlendi
                        printf("\n[MONITOR] Process %d sonlandı\n", pid);
                        fflush(stdout);
                        
                        shared_data->processes[i].is_active = 0;
                        shared_data->processes[i].status = STATUS_TERMINATED;
                        shared_data->process_count--;
                        
                        // Diğer instance'lara bildir
                        send_ipc_message(CMD_TERMINATE, pid, "");
                    } else if (result == -1 && errno == ECHILD) {
                        // Process başka yerde temizlenmiş
                        shared_data->processes[i].is_active = 0;
                        shared_data->processes[i].status = STATUS_TERMINATED;
                        shared_data->process_count--;
                    }
                }
                
                // DETACHED mode process'ler için kill(pid, 0) ile kontrol et
                if (shared_data->processes[i].mode == MODE_DETACHED) {
                    // kill(pid, 0) ile process var mı kontrol et
                    if (kill(pid, 0) == -1 && errno == ESRCH) {
                        // Process gerçekten yok
                        printf("\n[MONITOR] Process %d sonlandı\n", pid);
                        fflush(stdout);
                        
                        shared_data->processes[i].is_active = 0;
                        shared_data->processes[i].status = STATUS_TERMINATED;
                        shared_data->process_count--;
                        
                        // Diğer instance'lara bildir
                        send_ipc_message(CMD_TERMINATE, pid, "");
                    }
                    // EPERM veya başka hata = process hala var, dokunma
                }
            }
        }
        
        // Tüm zombie process'leri temizle (genel temizlik)
        int status;
        while (waitpid(-1, &status, WNOHANG) > 0) {
            // Zombie bulundu ve temizlendi
        }
        
        sem_unlock();
    }
    
    return NULL;
}

/*
 * ipc_listener_thread_func - IPC Mesaj Dinleme Thread Fonksiyonu
 * --------------------------------------------------------------
 * Message Queue'dan gelen mesajları dinleyen ve işleyen thread.
 * Her 100ms'de bir kuyruktan mesaj okumaya çalışır.
 * 
 * İŞLEVİ:
 * - Diğer instance'lardan gelen CMD_START ve CMD_TERMINATE mesajlarını alır
 * - Kendi gönderdiği mesajları atlar (sender_pid kontrolü)
 * - Mesaja göre kullanıcıyı bilgilendirir
 * - CMD_TERMINATE için shared memory'yi günceller (senkronizasyon)
 * 
 * BU SAYEDE:
 * - Terminal A'da process başlatıldığında Terminal B'de bildirim görünür
 * - Bir instance'da process sonlandırıldığında diğerleri haberdar olur
 * - Tüm instance'lar senkronize kalır
 */
void *ipc_listener_thread_func(void *arg) {
    (void)arg;
    Message msg;
    
    while (running) {
        // Mesaj bekle (timeout ile)
        ssize_t result = msgrcv(msgq_id, &msg, sizeof(Message) - sizeof(long), 
                                1, IPC_NOWAIT);
        
        if (result > 0) {
            // Kendi mesajını atla
            if (msg.sender_pid == getpid()) {
                continue;
            }
            
            // Mesajı işle - Görünür şekilde yazdır
            if (msg.command == CMD_START) {
                printf("\n[SUCCESS] Process başlatıldı: PID %d (başka instance'dan)\n", msg.target_pid);
                fflush(stdout);
            } else if (msg.command == CMD_TERMINATE) {
                printf("\n[INFO] Process sonlandırıldı: PID %d (başka instance'dan)\n", msg.target_pid);
                fflush(stdout);
                
                // Shared memory'den de sil (senkronize kal)
                sem_lock();
                for (int i = 0; i < MAX_PROCESSES; i++) {
                    if (shared_data->processes[i].is_active && 
                        shared_data->processes[i].pid == msg.target_pid) {
                        shared_data->processes[i].is_active = 0;
                        shared_data->processes[i].status = STATUS_TERMINATED;
                        shared_data->process_count--;
                        break;
                    }
                }
                sem_unlock();
            }
        }
        
        usleep(100000); // 100ms bekle
    }
    
    return NULL;
}

/*
 * signal_handler - Sinyal İşleyici Fonksiyonu
 * -------------------------------------------
 * SIGINT (Ctrl+C) ve SIGTERM sinyallerini yakalar.
 * Sinyal alındığında global 'running' değişkenini 0 yapar,
 * bu da ana döngü ve thread'lerin düzgün şekilde sonlanmasını sağlar.
 * Graceful shutdown için kullanılır.
 */
void signal_handler(int signum) {
    if (signum == SIGINT || signum == SIGTERM) {
        running = 0;
    }
}

/*
 * main - Ana Fonksiyon
 * --------------------
 * Programın giriş noktası. Tüm bileşenleri başlatır ve ana döngüyü çalıştırır.
 * 
 * BAŞLATMA SIRASI:
 * 1. Sinyal işleyicileri ayarla (SIGINT, SIGTERM)
 * 2. IPC kaynaklarını başlat (shared memory, semaphore, message queue)
 * 3. Monitor thread'i başlat (process izleme)
 * 4. IPC listener thread'i başlat (mesaj dinleme)
 * 5. Ana menü döngüsüne gir
 * 
 * ANA DÖNGÜ:
 * - Menüyü göster
 * - Kullanıcı seçimini al
 * - İlgili fonksiyonu çağır
 * 
 * SONLANDIRMA (running = 0 olunca):
 * 1. Thread'lerin bitmesini bekle (pthread_join)
 * 2. Kendi başlattığı ATTACHED process'leri sonlandır (SIGTERM)
 * 3. IPC kaynaklarını temizle
 * 
 * NOT: DETACHED process'ler çalışmaya devam eder (tasarım gereği)
 */
int main(void) {
    // Sinyal işleyicileri ayarla
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    // SIGCHLD'i ignore etme - monitor thread waitpid kullanacak
    // signal(SIGCHLD, SIG_IGN); // Bu satırı kaldırdık
    
    // IPC kaynaklarını başlat
    init_ipc();
    
    // Thread'leri başlat
    if (pthread_create(&monitor_thread_id, NULL, monitor_thread_func, NULL) != 0) {
        perror("pthread_create (monitor)");
        cleanup_ipc();
        exit(1);
    }
    
    if (pthread_create(&ipc_thread_id, NULL, ipc_listener_thread_func, NULL) != 0) {
        perror("pthread_create (ipc)");
        cleanup_ipc();
        exit(1);
    }
    
    // Banner'ı göster
    print_banner();
    
    // Ana menü döngüsü
    int choice;
    
    while (running) {
        display_menu();
        
        if (scanf("%d", &choice) != 1) {
            // Hatalı giriş, buffer'ı temizle
            int c;
            while ((c = getchar()) != '\n' && c != EOF);
            printf("[ERROR] Geçersiz seçim\n");
            continue;
        }
        
        switch (choice) {
            case 1:
                start_process();
                break;
            case 2:
                list_processes();
                break;
            case 3:
                terminate_process();
                break;
            case 0:
                printf("[INFO] Çıkış yapılıyor...\n");
                running = 0;
                break;
            default:
                printf("[ERROR] Geçersiz seçim\n");
                break;
        }
    }
    
    // Thread'leri bekle
    pthread_join(monitor_thread_id, NULL);
    pthread_join(ipc_thread_id, NULL);
    
    // Attached process'leri sonlandır
    sem_lock();
    
    pid_t my_pid = getpid();
    for (int i = 0; i < MAX_PROCESSES; i++) {
        if (shared_data->processes[i].is_active &&
            shared_data->processes[i].owner_pid == my_pid &&
            shared_data->processes[i].mode == MODE_ATTACHED) {
            
            printf("[INFO] Attached process sonlandırılıyor: PID %d\n", 
                   shared_data->processes[i].pid);
            
            kill(shared_data->processes[i].pid, SIGTERM);
            shared_data->processes[i].is_active = 0;
            shared_data->process_count--;
        }
    }
    
    sem_unlock();
    
    // Temizlik
    cleanup_ipc();
    
    printf("[INFO] Program sonlandı\n");
    return 0;
}
