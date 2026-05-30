#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <string.h>
#include <stdbool.h>
#include <sys/time.h>

#define THREAD_NUM 16
#define QUEUE_SIZE 100

// --- LOGLAMA SİSTEMİ ---
pthread_mutex_t log_mutex = PTHREAD_MUTEX_INITIALIZER;
void log_message(const char* message) {
    pthread_mutex_lock(&log_mutex);
    FILE* log_file = fopen("project.log", "a");
    if (log_file != NULL) {
        fprintf(log_file, "%s\n", message);
        fclose(log_file);
    } else {
        perror("Log dosyasi acilamadi");
    }
    pthread_mutex_unlock(&log_mutex);
}

// --- GÖREV (TASK) YAPISI ---
typedef struct {
    void (*task_function)(void* arg);
    void* arg;
} Task;

// --- THREAD POOL YAPISI ---
Task task_queue[QUEUE_SIZE];
int queue_count = 0;
int queue_front = 0;
int queue_rear = 0;

pthread_mutex_t queue_mutex;
pthread_cond_t queue_cond;             // Kuyruk boşken worker'ları bekletmek için [cite: 55]
pthread_cond_t queue_not_full_cond;    // Kuyruk doluyken producer'ı bekletmek için

bool shutdown_flag = false;
int active_threads = 0;
int total_tasks_completed = 0;

// --- GÖREV FONKSİYONLARI ---

// 1. Asal Sayı Kontrolü (Prime Check) [cite: 56]
void task_prime_check(void* arg) {
    long num = (long)arg;
    int is_prime = 1;
    if (num <= 1) is_prime = 0;
    for (long i = 2; i * i <= num; i++) {
        if (num % i == 0) { is_prime = 0; break; }
    }
    // Performans için konsola yazmıyoruz, sadece işi yapıyoruz. 
    // Log dosyasını çok şişirmemek adına asal görevleri loglamıyoruz.
}

// 2. Metin Satır Sayma (Line Count) [cite: 56]
void task_line_count(void* arg) {
    char* filename = (char*)arg;
    FILE* file = fopen(filename, "r");
    if (!file) {
        perror("Dosya acma hatasi (Satir Sayma)");
        return;
    }
    int lines = 0;
    char ch;
    while (!feof(file)) {
        ch = fgetc(file);
        if (ch == '\n') lines++;
    }
    fclose(file);
    char msg[100];
    sprintf(msg, "GOREV: Satir Sayma - Dosya: %s, Satir: %d", filename, lines);
    log_message(msg);
    free(arg); 
}

// 3. Dosya Hash Hesaplama (Basit Checksum) [cite: 56]
void task_file_hash(void* arg) {
    char* filename = (char*)arg;
    FILE* file = fopen(filename, "rb");
    if (!file) {
        perror("Dosya acma hatasi (Hash)");
        return;
    }
    unsigned long hash = 5381;
    int c;
    while ((c = fgetc(file)) != EOF) {
        hash = ((hash << 5) + hash) + c; 
    }
    fclose(file);
    char msg[100];
    sprintf(msg, "GOREV: Hash Hesaplama - Dosya: %s, Hash: %lu", filename, hash);
    log_message(msg);
    free(arg);
}

// --- WORKER THREAD DÖNGÜSÜ ---
void* worker_thread(void* arg) {
    int id = *((int*)arg);
    free(arg);
    
    while (1) {
        pthread_mutex_lock(&queue_mutex);
        
        // Kuyruk boşsa ve sistem kapanmıyorsa bekle [cite: 55]
        while (queue_count == 0 && !shutdown_flag) {
            pthread_cond_wait(&queue_cond, &queue_mutex);
        }
        
        // Sistem kapanma emri aldıysa ve kuyruk boşsa çık
        if (shutdown_flag && queue_count == 0) {
            pthread_mutex_unlock(&queue_mutex);
            break;
        }
        
        // Görevi Kuyruktan Al
        Task task = task_queue[queue_front];
        queue_front = (queue_front + 1) % QUEUE_SIZE;
        queue_count--;
        active_threads++;
        
        // Kuyrukta yer açıldı! Görev eklemek için bekleyen ana thread'i uyandır
        pthread_cond_signal(&queue_not_full_cond);
        
        pthread_mutex_unlock(&queue_mutex);
        
        // Görevi Yürüt
        task.task_function(task.arg);
        
        pthread_mutex_lock(&queue_mutex);
        active_threads--;
        total_tasks_completed++;
        pthread_mutex_unlock(&queue_mutex);
    }
    
    char msg[50];
    sprintf(msg, "SISTEM: Worker Thread %d kapandi.", id);
    log_message(msg);
    return NULL;
}

// --- GÖREV EKLEME (PRODUCER) ---
void submit_task(Task task) {
    pthread_mutex_lock(&queue_mutex);
    
    // Kuyruk doluysa ana thread'i (üreticiyi) uyut
    while (queue_count == QUEUE_SIZE) {
        pthread_cond_wait(&queue_not_full_cond, &queue_mutex);
    }
    
    task_queue[queue_rear] = task;
    queue_rear = (queue_rear + 1) % QUEUE_SIZE;
    queue_count++;
    
    // İş eklendiği için, bekleyen worker thread'i uyandır [cite: 55]
    pthread_cond_signal(&queue_cond);
    
    pthread_mutex_unlock(&queue_mutex);
}

// Test için geçici dosyalar oluşturma fonksiyonu
void create_dummy_files() {
    FILE *f1 = fopen("test1.txt", "w");
    fprintf(f1, "Satir 1\nSatir 2\nSatir 3\n");
    fclose(f1);
    
    FILE *f2 = fopen("test2.txt", "w");
    fprintf(f2, "Marmara Universitesi\nSistem Programlama\nTest\nSatir\n");
    fclose(f2);
}

// --- ANA FONKSİYON ---
int main() {
    struct timeval start, end;
    gettimeofday(&start, NULL); 
    
    // Log dosyasını temizle/başlat
    FILE* log_init = fopen("project.log", "w");
    fprintf(log_init, "--- THREAD POOL LOG BASLANGICI ---\n");
    fclose(log_init);
    
    create_dummy_files();
    
    pthread_t threads[THREAD_NUM];
    pthread_mutex_init(&queue_mutex, NULL);
    pthread_cond_init(&queue_cond, NULL);
    pthread_cond_init(&queue_not_full_cond, NULL);
    
    log_message("SISTEM: Thread havuzu baslatiliyor...");
    
    // İşçi Thread'leri Başlat [cite: 52]
    for (int i = 0; i < THREAD_NUM; i++) {
        int* id = malloc(sizeof(int));
        *id = i + 1;
        if (pthread_create(&threads[i], NULL, &worker_thread, id) != 0) {
            perror("Thread olusturma hatasi");
        }
    }
    
    // 1. Görev Tipi: İş Yükü (50.000 adet görev ekleniyor)
    for (long i = 10000000; i < 10500000; i++) {
        Task t = { .task_function = &task_prime_check, .arg = (void*)i };
        submit_task(t);
    }
    
    // 2. ve 3. Görev Tiplerinin Eklenmesi
    char* f1 = strdup("test1.txt");
    Task t2 = { .task_function = &task_line_count, .arg = f1 };
    submit_task(t2);
    
    char* f2 = strdup("test2.txt");
    Task t3 = { .task_function = &task_file_hash, .arg = f2 };
    submit_task(t3);
    
    // Sistemi Kapatma (Graceful Shutdown) [cite: 57]
    log_message("SISTEM: Kapatma (Shutdown) sinyali gonderiliyor...");
    pthread_mutex_lock(&queue_mutex);
    shutdown_flag = true;
    pthread_cond_broadcast(&queue_cond); // Tüm bekleyenleri uyandır
    pthread_mutex_unlock(&queue_mutex);
    
    for (int i = 0; i < THREAD_NUM; i++) {
        pthread_join(threads[i], NULL);
    }
    
    pthread_mutex_destroy(&queue_mutex);
    pthread_cond_destroy(&queue_cond);
    pthread_cond_destroy(&queue_not_full_cond);
    
    // Performans Raporlama [cite: 58]
    gettimeofday(&end, NULL);
    double elapsed = (end.tv_sec - start.tv_sec) + ((end.tv_usec - start.tv_usec)/1000000.0);
    
    printf("--- PERFORMANS DEGERLENDIRMESI ---\n");
    printf("Toplam Is Suresi: %.4f saniye\n", elapsed);
    printf("Kullanilan Thread Sayisi: %d\n", THREAD_NUM);
    printf("Toplam Tamamlanan Is Sayisi: %d\n", total_tasks_completed);
    printf("Kuyruk Kapasitesi ve Doluluk (Max): %d\n", QUEUE_SIZE);
    
    log_message("SISTEM: Program basariyla sonlandi.");
    return 0;
}