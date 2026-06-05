"""
distribuido_client.py
---------------------
Cliente de consola para el servidor distribuido.
Conecta por TCP, envía tareas JSON y muestra los resultados
a medida que los workers los devuelven.

Protocolo: cada mensaje es una línea JSON terminada en '\\n'.
El cliente usa un hilo receptor dedicado para leer respuestas
mientras el hilo principal lee comandos del usuario.

Uso:
    python distribuido_client.py
"""

import socket
import threading
import json


# ─────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────
HOST = "localhost"
PORT = 9000


# ─────────────────────────────────────────────
# HILO RECEPTOR: lee respuestas del servidor
# ─────────────────────────────────────────────

def receptor(sock: socket.socket, stop_event: threading.Event):
    """
    Corre en un hilo separado. Lee líneas JSON del servidor
    y las muestra en consola sin bloquear al hilo principal.

    Args:
        sock       (socket.socket):   Socket conectado al servidor.
        stop_event (threading.Event): Señal para terminar el hilo.
    """
    buffer = ""
    while not stop_event.is_set():
        try:
            chunk = sock.recv(4096).decode("utf-8")
            if not chunk:
                print("\n[CLIENT] Servidor cerró la conexión.")
                stop_event.set()
                break
            buffer += chunk

            # Procesa todas las respuestas completas del buffer
            while "\n" in buffer:
                linea, buffer = buffer.split("\n", 1)
                linea = linea.strip()
                if not linea:
                    continue
                try:
                    resp = json.loads(linea)
                    _mostrar_respuesta(resp)
                except json.JSONDecodeError:
                    print(f"  [!] Respuesta no parseable: {linea}")

        except OSError:
            if not stop_event.is_set():
                print("\n[CLIENT] Conexión perdida con el servidor.")
                stop_event.set()
            break


def _mostrar_respuesta(resp: dict):
    """Formatea e imprime la respuesta del servidor."""
    status = resp.get("status", "?")
    if status == "ok":
        print(
            f"\n  ✓ [{resp.get('ts', '')}] "
            f"tipo={resp.get('tipo')} | "
            f"resultado={resp.get('resultado')} | "
            f"procesado por {resp.get('worker')}"
        )
    else:
        print(f"\n  ✗ Error del servidor: {resp.get('mensaje', resp)}")
    print("Tarea > ", end="", flush=True)


# ─────────────────────────────────────────────
# ENVÍO DE TAREAS
# ─────────────────────────────────────────────

def enviar_tarea(sock: socket.socket, tipo: str, payload):
    """
    Serializa la tarea como JSON y la envía al servidor.

    Args:
        sock    (socket.socket): Socket conectado.
        tipo    (str):           Tipo de tarea ('suma', 'eco', 'mayusculas').
        payload (any):           Datos de la tarea.
    """
    tarea = {"tipo": tipo, "payload": payload}
    mensaje = json.dumps(tarea, ensure_ascii=False) + "\n"
    sock.sendall(mensaje.encode("utf-8"))


# ─────────────────────────────────────────────
# MENÚ DE AYUDA
# ─────────────────────────────────────────────

AYUDA = """
  Comandos disponibles:
    eco    <texto>           → devuelve el mismo texto
    mayus  <texto>           → devuelve el texto en mayúsculas
    suma   <n1> <n2> ...     → suma los números dados
    ayuda                    → muestra este mensaje
    salir                    → desconecta y cierra

  Ejemplos:
    eco    Hola mundo
    mayus  hola mundo
    suma   10 20 30 5
"""


# ─────────────────────────────────────────────
# BUCLE PRINCIPAL DE COMANDOS
# ─────────────────────────────────────────────

def iniciar_chat(sock: socket.socket):
    """
    Bucle de entrada del usuario. Parsea el comando, construye el
    payload y lo envía al servidor.

    Args:
        sock (socket.socket): Socket conectado al servidor.
    """
    stop_event = threading.Event()

    # Inicia hilo receptor de respuestas
    t_rx = threading.Thread(
        target=receptor,
        args=(sock, stop_event),
        daemon=True
    )
    t_rx.start()

    print(AYUDA)

    while not stop_event.is_set():
        try:
            linea = input("Tarea > ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\n[CLIENT] Saliendo...")
            break

        if not linea:
            continue

        partes = linea.split(maxsplit=1)
        cmd = partes[0].lower()
        arg = partes[1] if len(partes) > 1 else ""

        if cmd == "salir":
            print("[CLIENT] Desconectando.")
            break

        elif cmd == "ayuda":
            print(AYUDA)

        elif cmd == "eco":
            if not arg:
                print("  [!] Uso: eco <texto>")
                continue
            enviar_tarea(sock, "eco", arg)

        elif cmd == "mayus":
            if not arg:
                print("  [!] Uso: mayus <texto>")
                continue
            enviar_tarea(sock, "mayusculas", arg)

        elif cmd == "suma":
            if not arg:
                print("  [!] Uso: suma <n1> <n2> ...")
                continue
            try:
                numeros = [float(x) for x in arg.split()]
                enviar_tarea(sock, "suma", numeros)
            except ValueError:
                print("  [!] Todos los argumentos deben ser números.")

        else:
            print(f"  [!] Comando desconocido: '{cmd}'. Escribí 'ayuda' para ver los disponibles.")

    stop_event.set()


# ─────────────────────────────────────────────
# PUNTO DE ENTRADA
# ─────────────────────────────────────────────

if __name__ == "__main__":
    print(f"[CLIENT] Conectando a {HOST}:{PORT}...")

    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((HOST, PORT))
        print(f"[CLIENT] Conectado.\n")

    except ConnectionRefusedError:
        print(f"[CLIENT] No se pudo conectar a {HOST}:{PORT}.")
        print("[CLIENT] Asegurate de que distribuido_server.py esté corriendo.")
        exit(1)

    except OSError as e:
        print(f"[CLIENT] Error de red: {e}")
        exit(1)

    try:
        iniciar_chat(sock)
    finally:
        sock.close()
        print("[CLIENT] Socket cerrado.")
