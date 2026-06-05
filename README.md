# Servidor distribuido con pool de workers

Sistema cliente-servidor TCP con distribución de tareas concurrente. El servidor mantiene una cola interna y un pool de hilos workers; el cliente envía tareas por consola y recibe resultados de forma asíncrona.

---

## Archivos

| Archivo | Rol |
| --- | --- |
| `distribuido_server.py` | Servidor TCP con cola interna y pool de 4 hilos workers |
| `distribuido_client.py` | Cliente de consola con hilo receptor independiente |

## Requisitos

- Python 3.8+
- Sin dependencias externas (solo librería estándar)

---

## Cómo ejecutarlo

Abrir dos terminales en la misma carpeta.

**Terminal 1 — servidor:**

```bash
python distribuido_server.py
```

Verás:

```bash
[WORKER] Worker-1 iniciado.
[WORKER] Worker-2 iniciado.
[WORKER] Worker-3 iniciado.
[WORKER] Worker-4 iniciado.
[SERVER] Escuchando en localhost:9000 — pool de 4 workers.
[SERVER] Esperando clientes... (Ctrl+C para detener)
```

**Terminal 2 — cliente:**

```bash
python distribuido_client.py
```

Verás:

```bash
[CLIENT] Conectado.

  Comandos disponibles:
    eco    <texto>           → devuelve el mismo texto
    mayus  <texto>           → devuelve el texto en mayúsculas
    suma   <n1> <n2> ...     → suma los números dados
    ayuda                    → muestra este mensaje
    salir                    → desconecta y cierra
```

---

## ¿Qué puede hacer?

| Comando | Ejemplo | Resultado |
| --- | --- | --- |
| `eco <texto>` | `eco hola mundo` | `resultado: hola mundo` |
| `mayus <texto>` | `mayus hola mundo` | `resultado: HOLA MUNDO` |
| `suma <números>` | `suma 10 20 30 5` | `resultado: 65.0` |
| `ayuda` | `ayuda` | Lista de comandos disponibles |
| `salir` | `salir` | Desconecta y cierra el cliente |

Cada respuesta del servidor incluye el resultado, el worker que procesó la tarea y el timestamp:

```bash
  ✓ [2026-04-17T14:32:05.123] tipo=suma | resultado=65.0 | procesado por Worker-3
```

---

## Concurrencia

Se pueden abrir **múltiples terminales** con `distribuido_client.py` y enviar tareas simultáneamente. El servidor las distribuye entre los workers disponibles. Para cambiar el número de workers, hay que editar la constante en `distribuido_server.py`:

```python
POOL_SIZE = 4  
```

## Detener el servidor

Presionar `Ctrl+C` en la terminal del servidor. Los workers terminan limpiamente al vaciar las tareas pendientes.
