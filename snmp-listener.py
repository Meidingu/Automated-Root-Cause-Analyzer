# snmp_listener_async.py
import asyncio
import json
import time
from confluent_kafka import Producer

# pysnmp imports (asyncio backend)
from pysnmp.hlapi.asyncio import SnmpEngine
from pysnmp.entity.rfc3413 import ntfrcv
from pysnmp.carrier.asyncio.dgram import udp
# fallback dispatcher class (only used if engine lacks a dispatcher)
try:
    from pysnmp.carrier.asyncio.dispatch import AsyncioDispatcher
except Exception:
    AsyncioDispatcher = None

KAFKA_TOPIC = "network-alarms"
KAFKA_BOOTSTRAP = "localhost:9092"

producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


def kafka_delivery_report(err, msg):
    if err is not None:
        print("Delivery failed:", err)


def send_to_kafka(trap):
    try:
        payload = json.dumps(trap).encode("utf-8")
        producer.produce(KAFKA_TOPIC, payload, callback=kafka_delivery_report)
        producer.poll(0)
        print("Queued to Kafka:", trap)
    except Exception as e:
        print("Failed to produce to Kafka:", e)


def cbFun(snmpEngine, stateReference, contextEngineId, contextName, varBinds, cbCtx):
    trap_data = {}
    for name, val in varBinds:
        trap_data[str(name.prettyPrint())] = str(val.prettyPrint())

    # add metadata: context, engine id, timestamp, and source IP if available
    trap_data["_contextName"] = str(contextName)
    trap_data["_engineId"] = str(contextEngineId)
    trap_data["_received_ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    # attempt to get source info safely (many pysnmp versions don't expose transport info)
    try:
        # cbCtx is opaque across versions; try common patterns without touching deprecated engine props
        transport_info = getattr(cbCtx, "transportInfo", None)
        if transport_info:
            trap_data["_source"] = f"{transport_info[0]}:{transport_info[1]}"
    except Exception:
        pass

    send_to_kafka(trap_data)


def get_dispatcher_for_engine(snmpEngine):
    """
    Return or create a dispatcher usable with this SnmpEngine.
    Do NOT access legacy attributes (transportDispatcher) to avoid DeprecationWarning.
    """
    # 1) try modern attribute name
    td = getattr(snmpEngine, "transport_dispatcher", None)
    if td is not None:
        return td

    # 2) create an AsyncioDispatcher and attach it (if available)
    if AsyncioDispatcher is not None:
        try:
            dispatcher = AsyncioDispatcher()
            # attach under modern attribute name if possible
            try:
                setattr(snmpEngine, "transport_dispatcher", dispatcher)
            except Exception:
                # ignore if not writable
                pass
            return dispatcher
        except Exception as e:
            raise RuntimeError(f"Failed to create AsyncioDispatcher: {e}")

    # 3) nothing available
    return None


async def run_dispatcher(snmpEngine, listen_host, listen_port):
    td = get_dispatcher_for_engine(snmpEngine)
    if td is None:
        raise RuntimeError(
            "No transport dispatcher available. Ensure pysnmp asyncio backend is present."
        )

    # Use modern method/property names (fall back to older names on the dispatcher object itself only if needed)
    domain = getattr(udp, "DOMAIN_NAME", None) or getattr(udp, "domainName", None)
    # create an instance to find the open_server_mode method name
    udp_transport = udp.UdpTransport()
    open_server = getattr(udp_transport, "open_server_mode", None) or getattr(udp_transport, "openServerMode", None)

    if domain is None or open_server is None:
        raise RuntimeError("udp transport API mismatch in pysnmp on this system.")

    # Register transport using the dispatcher object (use modern register_transport if available)
    reg_fn = getattr(td, "register_transport", None) or getattr(td, "registerTransport", None)
    if reg_fn is None:
        raise RuntimeError("Dispatcher object does not expose register_transport method.")

    reg_fn(domain, open_server((listen_host, listen_port)))

    job_fn = getattr(td, "job_started", None) or getattr(td, "jobStarted", None)
    if job_fn is None:
        raise RuntimeError("Dispatcher object does not expose job_started method.")
    job_fn(1)

    loop = asyncio.get_running_loop()
    # prefer modern run_dispatcher method on dispatcher
    run_disp = getattr(td, "run_dispatcher", None) or getattr(td, "runDispatcher", None)
    if run_disp is None:
        raise RuntimeError("Dispatcher object does not expose run_dispatcher method.")
    await loop.run_in_executor(None, run_disp)


async def main(host="0.0.0.0", port=1162):
    snmpEngine = SnmpEngine()
    ntfrcv.NotificationReceiver(snmpEngine, cbFun)

    print(f"Listening for SNMP traps on {host}:{port} ... Press Ctrl+C to stop.")

    try:
        await run_dispatcher(snmpEngine, host, port)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print("Runtime error starting dispatcher:", e)
    finally:
        # close dispatcher using modern close_dispatcher if available
        td = getattr(snmpEngine, "transport_dispatcher", None)
        try:
            if td is not None:
                close_fn = getattr(td, "close_dispatcher", None) or getattr(td, "closeDispatcher", None)
                if close_fn:
                    close_fn()
        except Exception:
            pass
        try:
            producer.flush(5)
        except Exception:
            pass
        print("Shutdown complete.")


def run():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    try:
        loop.run_until_complete(main())
    except KeyboardInterrupt:
        print("\nStopping...")
        for task in asyncio.all_tasks(loop):
            task.cancel()
        try:
            loop.run_until_complete(asyncio.sleep(0.1))
        except Exception:
            pass
    finally:
        loop.close()


if __name__ == "__main__":
    run()
