"""
distribuido_server.py
---------------------
Servidor distribuido que recibe tareas por socket TCP y las despacha
a un pool de hilos workers para procesarlas de forma concurrente.

Arquitectura:
    cliente → servidor principal (puerto 9000)
             → cola interna (queue.Queue)
             → pool de N hilos workers
             → resultado de vuelta al cliente

Cada hilo worker extrae tareas de la cola, las procesa y escribe
la respuesta directamente en el socket del cliente que la originó.

Uso:
    python distribuido_server.py
"""

import socket
import threading
import queue
import signal
import errno
import json
import time
from datetime import datetime


# ─────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────
HOST            = "localhost"
PORT            = 9000
POOL_SIZE       = 4          # Número de hilos en el pool de workers
TASK_QUEUE_SIZE = 100        # Máximo de tareas pendientes en la cola interna


# ─────────────────────────────────────────────
# COLA INTERNA DE TAREAS
# ─────────────────────────────────────────────

# queue.Queue es thread-safe: varios hilos pueden hacer get()/put()
# de forma simultánea sin condiciones de carrera.
task_queue: queue.Queue = queue.Queue(maxsize=TASK_QUEUE_SIZE)


# ─────────────────────────────────────────────
# PROCESADOR DE TAREAS (lógica de negocio)
# ─────────────────────────────────────────────

def procesar_tarea(tarea: dict) -> dict:
    """
    Procesa una tarea y devuelve el resultado.
    En producción esta función llamaría a la BD, una API externa, etc.

    Args:
        tarea (dict): Payload deserializado recibido del cliente.
                      Campos esperados: {"tipo": str, "payload": any}

    Returns:
        dict: Resultado con campos {"status", "resultado", "worker", "ts"}
    """
    tipo    = tarea.get("tipo", "desconocido")
    payload = tarea.get("payload", "")

    # Simula trabajo real con un retardo proporcional al tipo
    tiempos = {"suma": 0.1, "eco": 0.05, "mayusculas": 0.08}
    time.sleep(tiempos.get(tipo, 0.15))

    # Procesamiento según el tipo de tarea
    if tipo == "suma":
        nums = payload if isinstance(payload, list) else []
        resultado = sum(nums)

    elif tipo == "eco":
        resultado = payload

    elif tipo == "mayusculas":
        resultado = str(payload).upper()

    else:
        resultado = f"Tipo de tarea desconocido: '{tipo}'"

    return {
        "status":    "ok",
        "tipo":      tipo,
        "resultado": resultado,
        "worker":    threading.current_thread().name,
        "ts":        datetime.now().isoformat(timespec="milliseconds"),
    }


# ─────────────────────────────────────────────
# WORKER: hilo que consume la cola
# ─────────────────────────────────────────────

def worker_loop():
    """
    Bucle del hilo worker. Extrae items de la cola y los procesa.
    Cada item es una tupla (tarea_dict, socket_cliente).
    El hilo termina cuando recibe la señal de parada (None, None).
    """
    nombre = threading.current_thread().name
    print(f"[WORKER] {nombre} iniciado.")

    while True:
        # get() bloquea hasta que haya algo en la cola
        item = task_queue.get()

        # None es la señal de apagado — reencola para avisar al siguiente hilo
        if item is None:
            task_queue.put(None)
            break

        tarea, conn_cliente = item

        try:
            resultado = procesar_tarea(tarea)
            respuesta = json.dumps(resultado, ensure_ascii=False)
            # Agrega delimitador de línea para que el cliente pueda segmentar
            conn_cliente.sendall((respuesta + "\n").encode("utf-8"))
            print(f"[WORKER] {nombre} completó tarea tipo='{tarea.get('tipo')}'.")

        except (BrokenPipeError, ConnectionResetError):
            print(f"[WORKER] {nombre}: cliente desconectado antes de recibir el resultado.")

        except Exception as e:
            # Error inesperado: intenta avisar al cliente y sigue
            try:
                error_resp = json.dumps({"status": "error", "mensaje": str(e)})
                conn_cliente.sendall((error_resp + "\n").encode("utf-8"))
            except Exception:
                pass
            print(f"[WORKER] {nombre}: error procesando tarea — {e}")

        finally:
            task_queue.task_done()

    print(f"[WORKER] {nombre} detenido.")


# ─────────────────────────────────────────────
# RECEPTOR: hilo que atiende un cliente
# ─────────────────────────────────────────────

def atender_cliente(conn: socket.socket, addr: tuple):
    """
    Lee mensajes JSON del cliente, los encola para los workers
    y mantiene la conexión abierta hasta que el cliente se desconecte.

    Protocolo: cada mensaje es una línea JSON terminada en '\\n'.
    El cliente puede enviar múltiples tareas y esperar resultados
    de forma asíncrona.

    Args:
        conn (socket.socket): Socket del cliente.
        addr (tuple): (ip, puerto) del cliente.
    """
    ip = addr[0]
    print(f"[SERVER] Conexión aceptada de {ip}:{addr[1]}")
    buffer = ""

    try:
        while True:
            chunk = conn.recv(4096).decode("utf-8")
            if not chunk:
                break
            buffer += chunk

            # Procesa todas las líneas completas del buffer
            while "\n" in buffer:
                linea, buffer = buffer.split("\n", 1)
                linea = linea.strip()
                if not linea:
                    continue

                try:
                    tarea = json.loads(linea)
                except json.JSONDecodeError:
                    err = json.dumps({"status": "error", "mensaje": "JSON inválido"})
                    conn.sendall((err + "\n").encode("utf-8"))
                    continue

                try:
                    # Encola la tarea con referencia al socket del cliente
                    task_queue.put((tarea, conn), block=False)
                    print(f"[SERVER] Tarea encolada de {ip}: tipo='{tarea.get('tipo')}'")
                except queue.Full:
                    err = json.dumps({"status": "error", "mensaje": "Servidor saturado, reintentá más tarde."})
                    conn.sendall((err + "\n").encode("utf-8"))

    except ConnectionResetError:
        print(f"[SERVER] Cliente {ip} cortó la conexión abruptamente.")
    finally:
        conn.close()
        print(f"[SERVER] Conexión cerrada con {ip}.")


# ─────────────────────────────────────────────
# INICIALIZACIÓN DEL SOCKET DEL SERVIDOR
# ─────────────────────────────────────────────

def inicializar_socket() -> socket.socket:
    """
    Crea y configura el socket TCP del servidor.

    Returns:
        socket.socket: Socket listo para aceptar conexiones.

    Raises:
        RuntimeError: Si el puerto está en uso u ocurre otro error de red.
    """
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        # SO_REUSEADDR evita "Address already in use" al reiniciar el server
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((HOST, PORT))
        srv.listen(10)
        print(f"[SERVER] Escuchando en {HOST}:{PORT} — pool de {POOL_SIZE} workers.")
        return srv
    except OSError as e:
        srv.close()
        if e.errno == errno.EADDRINUSE:
            raise RuntimeError(f"[SERVER] El puerto {PORT} ya está en uso.")
        raise RuntimeError(f"[SERVER] Error al iniciar socket: {e}")


# ─────────────────────────────────────────────
# BUCLE PRINCIPAL DE ACEPTACIÓN
# ─────────────────────────────────────────────

def aceptar_conexiones(srv: socket.socket):
    """
    Acepta clientes indefinidamente, despachando cada uno a un hilo
    separado para no bloquear el bucle de aceptación.
    Ctrl+C → SIGINT → cierra el socket → OSError desbloquea accept().
    """
    def _sigint(sig, frame):
        print("\n[SERVER] Señal recibida. Apagando...")
        srv.close()

    signal.signal(signal.SIGINT, _sigint)
    print("[SERVER] Esperando clientes... (Ctrl+C para detener)")

    while True:
        try:
            conn, addr = srv.accept()
            t = threading.Thread(
                target=atender_cliente,
                args=(conn, addr),
                daemon=True
            )
            t.start()
        except OSError:
            print("[SERVER] Socket cerrado. Saliendo del bucle.")
            break


# ─────────────────────────────────────────────
# PUNTO DE ENTRADA
# ─────────────────────────────────────────────

if __name__ == "__main__":
    # 1. Iniciar pool de workers
    workers = []
    for i in range(POOL_SIZE):
        t = threading.Thread(
            target=worker_loop,
            name=f"Worker-{i+1}",
            daemon=True
        )
        t.start()
        workers.append(t)

    # 2. Crear socket
    try:
        srv = inicializar_socket()
    except RuntimeError as e:
        print(e)
        exit(1)

    # 3. Aceptar conexiones hasta Ctrl+C
    try:
        aceptar_conexiones(srv)
    finally:
        srv.close()
        # Señal de parada al pool: un None desencadena la cadena de cierre
        task_queue.put(None)
        for t in workers:
            t.join(timeout=2)
        print("[SERVER] Servidor detenido.")
