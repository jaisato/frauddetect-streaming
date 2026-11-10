# Despliegue en produccion: VPS netcup + VPN privada (WireGuard) + GHCR

Guia operativa completa para desplegar **frauddetect-streaming** en un VPS de netcup cuya
superficie publica queda reducida a SSH y WireGuard: la API solo es accesible
desde dentro de la VPN privada.

## Arquitectura de despliegue

```
                 push tag vX.Y.Z
 Desarrollador ────────────────▶ GitHub
                                   │
                     ┌─────────────┴──────────────┐
                     │ GitHub Actions             │
                     │ 1. lint + tests            │
                     │ 2. build imagen Docker     │
                     │ 3. push a ghcr.io          │
                     │ 4. wg-quick up (VPN)       │
                     │ 5. ssh deploy@VPS          │
                     └─────────────┬──────────────┘
                                   │ tunel WireGuard (UDP 51820)
                 ┌─────────────────▼───────────────────┐
                 │ VPS netcup (Ubuntu 24.04)           │
                 │  ufw: solo 22/tcp y 51820/udp       │
                 │  wg0: 10.8.0.1/24 (red privada)     │
                 │  docker compose (prod):             │
                 │    caddy (TLS, bind IP VPN)         │
                 │    kafka + detector + api + redis + postgres                     │
                 └─────────────────────────────────────┘
```

## 1. Preparar el VPS (una sola vez)

1. Crea el VPS en netcup (recomendado: >= 4 vCPU / 8 GB RAM / 160 GB SSD) con Ubuntu 24.04.
2. Copia el proyecto y ejecuta el aprovisionamiento:

```bash
scp -r deploy root@IP_PUBLICA_VPS:/root/deploy
ssh root@IP_PUBLICA_VPS "bash /root/deploy/scripts/setup-vps.sh"
```

El script instala Docker, configura `ufw` (solo SSH + WireGuard expuestos),
`fail2ban`, crea el usuario `deploy` y levanta el servidor WireGuard `wg0`.

3. Anade tu clave publica SSH a `/home/deploy/.ssh/authorized_keys`.

## 2. Configurar la VPN privada

Genera un par de claves por cliente (tu portatil y el runner de CI):

```bash
wg genkey | tee cliente.key | wg pubkey > cliente.pub
```

En el VPS, anade un bloque `[Peer]` en `/etc/wireguard/wg0.conf` por cliente y
recarga: `systemctl restart wg-quick@wg0`.

Config del cliente (la usaras tambien como secreto `WG_CONFIG` en GitHub):

```ini
[Interface]
PrivateKey = <contenido de cliente.key>
Address = 10.8.0.10/32
DNS = 1.1.1.1

[Peer]
PublicKey = <clave publica del servidor>
Endpoint = IP_PUBLICA_VPS:51820
AllowedIPs = 10.8.0.0/24
PersistentKeepalive = 25
```

> Con `AllowedIPs = 10.8.0.0/24` solo el trafico hacia la red privada pasa por
> el tunel (split-tunnel), suficiente para desplegar y consumir la API.

## 3. Publicacion de imagenes en GHCR

El workflow `.github/workflows/deploy.yml` publica la imagen en
`ghcr.io/<tu_usuario>/frauddetect-streaming` al crear un tag `vX.Y.Z`.

En el VPS, autentica el pull (token clasico con scope `read:packages`):

```bash
echo "<GHCR_PAT>" | docker login ghcr.io -u <tu_usuario> --password-stdin
```

## 4. Primera instalacion en el VPS

```bash
ssh deploy@10.8.0.1            # ya dentro de la VPN
sudo mkdir -p /opt/frauddetect-streaming && sudo chown deploy:deploy /opt/frauddetect-streaming
git clone https://github.com/<tu_usuario>/frauddetect-streaming.git /opt/frauddetect-streaming   # o scp del repo
cd /opt/frauddetect-streaming
cp .env.example .env           # revisa y completa valores (GITHUB_OWNER, secretos...)
TAG=latest ./deploy/scripts/deploy.sh
```

La API queda servida por Caddy con TLS en `https://10.8.0.1` (certificado
interno autofirmado de Caddy) y en el puerto interno del servicio dentro del host.

## 5. Secretos de GitHub Actions

Configura en *Settings -> Secrets and variables -> Actions*:

| Secreto           | Contenido                                                        |
|-------------------|------------------------------------------------------------------|
| `WG_CONFIG`       | Config WireGuard completa del peer del runner (fichero .conf)     |
| `DEPLOY_HOST`     | IP del VPS dentro de la VPN (p. ej. `10.8.0.1`)                   |
| `DEPLOY_USER`     | `deploy`                                                          |
| `DEPLOY_SSH_KEY`  | Clave privada ed25519 cuyo par publico esta en el VPS             |
| `RAG_OPENAI_API_KEY` u otros del proyecto | Solo si aplica                            |

> Alternativa recomendada si prefieres no abrir WireGuard a los runners
> efimeros: instala un **runner self-hosted** dentro de la VPN y elimina el
> paso del tunel; el workflow funciona igual.

## 6. Operacion del dia a dia

| Accion              | Comando                                                                 |
|---------------------|-------------------------------------------------------------------------|
| Desplegar version   | `git tag v1.2.0 && git push --tags` (todo lo demas es automatico)       |
| Despliegue manual   | `TAG=v1.2.0 ./deploy/scripts/deploy.sh` en `/opt/frauddetect-streaming`           |
| Rollback            | `TAG=$(cat .last_tag) ./deploy/scripts/deploy.sh`                       |
| Logs                | `docker compose -f docker-compose.prod.yml logs -f --tail 100`          |
| Estado              | `docker compose -f docker-compose.prod.yml ps`                          |
| Backup de volumenes | `docker run --rm -v <vol>:/v -v /backup:/b alpine tar czf /b/vol.tgz /v`|

### Cambio de imagen de Kafka (de Bitnami a `apache/kafka`)

`bitnami/kafka:3.7` ya no se puede descargar de Docker Hub (Bitnami retiro sus
etiquetas en 2025): un VPS nuevo, o uno que haya purgado la imagen, no arrancaba.
El compose usa ahora la imagen oficial `apache/kafka` con sus datos en el volumen
`kafka-logs`, porque el formato y la ruta de los de Bitnami (`kafka-data`) no le
sirven. Al desplegar esta version en un VPS que ya tenia Kafka:

1. Espera a que el detector haya consumido lo pendiente (`docker compose -f
   docker-compose.prod.yml logs detector`) y para el simulador si esta activo: los
   mensajes que queden en los topicos de la imagen anterior no pasan a la nueva.
   Las alertas no se pierden: estan en PostgreSQL y, las pendientes, en su outbox.
2. Despliega como siempre. Los topicos se crean vacios, con 3 particiones, y el
   detector empieza por el principio de `transactions` (`auto.offset.reset=earliest`).
3. Comprobado el despliegue, borra el volumen antiguo:
   `docker volume rm frauddetect-streaming_kafka-data` (`docker volume ls` da el nombre).

## 7. Checklist de seguridad

- [x] `ufw` deniega todo excepto 22/tcp y 51820/udp; la API solo escucha en la VPN.
- [x] Caddy solo publica 80/443 en `VPN_BIND_IP` (obligatoria en `.env`): los puertos que publica
      Docker se saltan `ufw`, asi que esa IP de enlace es el control de acceso real.
- [x] La API exige `X-API-Key` (`FRAUD_API_KEY`, obligatoria en `.env`) en todo salvo `/health`:
      la VPN no distingue quien puede leer alertas o escribir en el estado de las tarjetas.
- [x] Contenedores con usuario no root y limites de memoria.
- [x] Imagenes ancladas por tag inmutable (semver + sha) publicadas en GHCR.
- [x] Secretos solo en GitHub Secrets y `.env` del VPS (permisos 600, fuera de git).
- [x] `fail2ban` activo para SSH; desactiva el login por password en `/etc/ssh/sshd_config`.
- [ ] Recomendado: backups programados de volumenes via cron + restic/borg a almacenamiento externo.
