# Gunakan image Python 3.9 slim sebagai base
FROM python:3.9-slim

# Set working directory di dalam container
WORKDIR /app

# Salin file requirements.txt terlebih dahulu (memanfaatkan Docker cache)
COPY requirements.txt .

# Install dependensi Python
# Tambahkan redis[hiredis] dan uhashring
RUN pip install --no-cache-dir -r requirements.txt redis[hiredis] uhashring

# Salin seluruh kode aplikasi dari folder 'src' ke '/app/src' di container
COPY ./src /app/src

# Perintah default yang akan dijalankan saat container启动
# Kita akan menjalankan main.py. NODE_ID dan NODE_TYPE akan di-set via docker-compose
CMD ["python", "src/main.py"]