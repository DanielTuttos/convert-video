# TRANSCODEX — Conversor de Video

Motor de conversión de video basado en FFmpeg, Flask y Docker.

## Requisitos

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) instalado y corriendo
- Nada más. 🎉

## Estructura de archivos

```
transcodex/
├── app.py               ← Backend Flask
├── index.html           ← Frontend
├── Dockerfile           ← Imagen Docker
├── docker-compose.yml   ← Orquestación
└── outputs/             ← Se crea automáticamente (archivos convertidos)
```

## Cómo usarlo

### 1. Levantar el servidor

```bash
docker compose up --build
```

La primera vez tardará unos minutos mientras descarga la imagen base e instala FFmpeg.

### 2. Abrir en el navegador

```
http://localhost:7860
```

### 3. Detener el servidor

```bash
docker compose down
```

## Comandos útiles

```bash
# Levantar en segundo plano (modo detached)
docker compose up -d --build

# Ver logs en tiempo real
docker compose logs -f

# Detener y eliminar contenedor
docker compose down

# Reconstruir imagen (si modificas app.py o index.html)
docker compose up --build
```

## Formatos soportados

| Tipo    | Formatos                              |
|---------|---------------------------------------|
| Video   | MP4, WEBM, AVI, MOV, MKV, FLV, WMV, MPEG, GIF |
| Audio   | MP3, AAC, WAV, OGG                    |

## Límites

- Máximo **10 archivos** por conversión
- Máximo **4 GB** por archivo
- Calidad configurable: Baja / Media / Alta
