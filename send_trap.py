# send_trap.py
from pysnmp.hlapi import (
    SnmpEngine,
    CommunityData,
    UdpTransportTarget,
    ContextData,
    NotificationType,
    ObjectIdentity,
    ObjectType,
    OctetString,
    sendNotification
)

TARGET = ('127.0.0.1', 1162)  # listening address:port for your trap receiver

def send_link_down_trap(target):
    # Build NotificationType for SNMPv2 linkDown trap (1.3.6.1.6.3.1.1.5.3)
    notif = NotificationType(
        ObjectIdentity('1.3.6.1.6.3.1.1.5.3')   # linkDown
    ).addVarBinds(
        # sysDescr.0 with a custom text payload
        ObjectType(ObjectIdentity('1.3.6.1.2.1.1.1.0'), OctetString('Link Down - test'))
    )

    # sendNotification returns a generator; use next(...) to get result tuple
    try:
        result = next(
            sendNotification(
                SnmpEngine(),
                CommunityData('public', mpModel=1),               # SNMP v2c
                UdpTransportTarget(target, timeout=1, retries=2),
                ContextData(),
                'trap',                                           # use 'trap' for v2 TRAP
                notif
            )
        )
    except Exception as e:
        print("Exception while sending SNMP trap:", e)
        return False

    # result is a 4-tuple: (errorIndication, errorStatus, errorIndex, varBinds)
    errorIndication, errorStatus, errorIndex, varBinds = result

    if errorIndication:
        print("Error indication:", errorIndication)
        return False
    elif errorStatus:
        print(f"Error status at {errorIndex}: {errorStatus.prettyPrint()}")
        return False
    else:
        print("SNMP Trap successfully sent to", target)
        return True

if __name__ == "__main__":
    send_link_down_trap(TARGET)
