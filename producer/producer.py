"""Simulates ICU patient monitors streaming vitals to Kafka."""
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "patient-vitals"
NUM_PATIENTS = 8
ANOMALY_RATE = 0.12
MIN_INTERVAL_SECONDS = 1
MAX_INTERVAL_SECONDS = 2

NORMAL_NOTES = [
    "Patient resting comfortably, vitals within expected range.",
    "No acute distress noted on rounds.",
    "Stable overnight, tolerating current treatment plan.",
    "Alert and oriented, mild fatigue reported.",
    "Vitals consistent with prior shift, no new concerns.",
    "Ambulated in room without difficulty.",
    "Family visited, patient in good spirits.",
    "Continuing current medication regimen, no changes needed.",
]

ANOMALY_NOTES = [
    "Patient reports shortness of breath, monitoring closely.",
    "Sudden onset of chest discomfort, physician notified.",
    "Increased work of breathing observed, oxygen support adjusted.",
    "Patient diaphoretic and tachycardic, rapid response considered.",
    "Desaturation event during ambulation, returned to bed rest.",
    "Acute change in mental status, escalating to attending.",
    "Cardiac monitor alarm triggered, reassessing patient.",
    "Patient unresponsive to verbal stimuli, code team alerted.",
]


def make_patients(count):
    """Assign each patient a stable baseline and room, set once at startup."""
    patients = {}
    for i in range(1, count + 1):
        patient_id = f"P{i:03d}"
        patients[patient_id] = {
            "room": f"ICU-{i}",
            "heart_rate": random.randint(65, 90),
            "blood_pressure_sys": random.randint(105, 130),
            "oxygen_saturation": random.randint(96, 99),
        }
    return patients


def jitter(value, spread):
    return value + random.randint(-spread, spread)


def make_reading(patient_id, baseline):
    """Build one vitals reading, occasionally overriding it into an anomaly."""
    is_anomaly = random.random() < ANOMALY_RATE

    heart_rate = jitter(baseline["heart_rate"], 4)
    blood_pressure_sys = jitter(baseline["blood_pressure_sys"], 5)
    oxygen_saturation = min(jitter(baseline["oxygen_saturation"], 1), 100)

    if is_anomaly:
        anomaly_type = random.choice(["tachycardia", "desaturation"])
        if anomaly_type == "tachycardia":
            heart_rate = random.randint(141, 175)
        else:
            oxygen_saturation = random.randint(82, 89)

    return {
        "patient_id": patient_id,
        "room": baseline["room"],
        "heart_rate": heart_rate,
        "blood_pressure_sys": blood_pressure_sys,
        "oxygen_saturation": oxygen_saturation,
        "doctor_shift_notes": random.choice(ANOMALY_NOTES if is_anomaly else NORMAL_NOTES),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def main():
    patients = make_patients(NUM_PATIENTS)
    patient_ids = list(patients.keys())

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Streaming vitals for {NUM_PATIENTS} patients to '{TOPIC}' at {BOOTSTRAP_SERVERS}")
    print("Press Ctrl-C to stop.")

    sent = 0
    try:
        while True:
            patient_id = random.choice(patient_ids)
            reading = make_reading(patient_id, patients[patient_id])
            producer.send(TOPIC, key=patient_id, value=reading)
            sent += 1
            print(
                f"[{sent}] {reading['patient_id']} room={reading['room']} "
                f"hr={reading['heart_rate']} spo2={reading['oxygen_saturation']}"
            )
            time.sleep(random.uniform(MIN_INTERVAL_SECONDS, MAX_INTERVAL_SECONDS))
    except KeyboardInterrupt:
        print(f"\nStopping. Sent {sent} readings, flushing producer.")
    finally:
        producer.flush()
        producer.close()
        print("Producer closed cleanly.")


if __name__ == "__main__":
    main()
