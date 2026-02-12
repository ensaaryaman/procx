# Makefile - ProcX Süreç Yönetim Sistemi
# İşletim Sistemleri Dönem Projesi

# Derleyici
CC = gcc

# Derleyici bayrakları
CFLAGS = -Wall -Wextra -pthread -D_POSIX_C_SOURCE=200809L 

# Hedef program adı
TARGET = procx

# Kaynak dosyalar
SOURCES = procx.c

# Nesne dosyaları
OBJECTS = $(SOURCES:.c=.o)

# Kütüphaneler
LIBS = -lrt -lpthread

# Ana hedef
all: $(TARGET)

# Program derleme
$(TARGET): $(OBJECTS)
	$(CC) $(CFLAGS) -o $(TARGET) $(OBJECTS) $(LIBS)
	@echo "✓ Derleme başarılı: $(TARGET)"

# .c dosyalarından .o dosyaları oluştur
%.o: %.c
	$(CC) $(CFLAGS) -c $< -o $@

# Temizlik
clean:
	rm -f $(OBJECTS) $(TARGET)
	@echo "✓ Temizlik tamamlandı"

# IPC kaynaklarını temizle
clean-ipc:
	@echo "IPC kaynakları temizleniyor..."
	-ipcrm -M $$(ipcs -q | grep procx | awk '{print $$2}') 2>/dev/null || true
	-rm -f /dev/shm/procx_shm 2>/dev/null || true
	-rm -f /dev/sem/procx_sem 2>/dev/null || true
	-rm -f /tmp/procx_mq 2>/dev/null || true
	@echo "✓ IPC kaynakları temizlendi"

# Tam temizlik (program + IPC kaynakları)
distclean: clean clean-ipc

# Çalıştır
run: $(TARGET)
	./$(TARGET)

# Yardım
help:
	@echo "ProcX Makefile Komutları:"
	@echo "  make          - Programı derle"
	@echo "  make clean    - Derlenmiş dosyaları temizle"
	@echo "  make clean-ipc - IPC kaynaklarını temizle"
	@echo "  make distclean - Tam temizlik (program + IPC)"
	@echo "  make run      - Programı derle ve çalıştır"
	@echo "  make help     - Bu yardım mesajını göster"

.PHONY: all clean clean-ipc distclean run help
