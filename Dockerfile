FROM python:3.12-slim

WORKDIR /app

# Слой с зависимостями кэшируется, пока requirements.txt не меняется
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bingx_pump_bot.py .

# Платформы передают свой порт через переменную PORT (Render и др.).
# Hugging Face Spaces: порт задаётся app_port в README Space (по умолчанию 8000).
ENV PORT=8000
EXPOSE 8000

CMD ["python", "bingx_pump_bot.py"]
