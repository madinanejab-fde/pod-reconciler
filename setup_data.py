import sqlite3
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

DB_PATH = Path("pod_erp.db")
POD_DIR = Path("sample_pods")


def init_db() -> None:
    POD_DIR.mkdir(exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript(
        """
        CREATE TABLE IF NOT EXISTS booked_orders (
            order_id TEXT PRIMARY KEY,
            customer_name TEXT NOT NULL,
            ordered_pallets INTEGER NOT NULL,
            pallet_rate REAL NOT NULL,
            linehaul_rate REAL NOT NULL,
            free_waiting_hours REAL NOT NULL DEFAULT 2.0,
            detention_rate_per_hr REAL NOT NULL DEFAULT 75.0,
            damage_deduction_per_pallet REAL NOT NULL DEFAULT 150.0,
            status TEXT NOT NULL DEFAULT 'DELIVERED_PENDING_POD'
        );

        CREATE TABLE IF NOT EXISTS generated_invoices (
            invoice_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL,
            gross_amount REAL NOT NULL,
            detention_charge REAL NOT NULL,
            damage_deduction REAL NOT NULL,
            final_invoice_amount REAL NOT NULL,
            approval_mode TEXT NOT NULL,
            status TEXT NOT NULL,
            notes TEXT,
            FOREIGN KEY (order_id) REFERENCES booked_orders(order_id)
        );
        """
    )

    orders = [
        ("ORD-1001", "Client A Logistics", 10, 120.0, 500.0, 2.0, 75.0, 150.0, "DELIVERED_PENDING_POD"),
        ("ORD-1002", "Client A Logistics", 10, 120.0, 500.0, 2.0, 75.0, 150.0, "DELIVERED_PENDING_POD"),
    ]

    cur.executemany(
        """
        INSERT OR REPLACE INTO booked_orders (
            order_id, customer_name, ordered_pallets, pallet_rate, linehaul_rate,
            free_waiting_hours, detention_rate_per_hr, damage_deduction_per_pallet, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        orders,
    )

    conn.commit()
    conn.close()
    print(f"Database initialized at {DB_PATH.resolve()}")


def make_pod_image(
    filename: str,
    order_id: str,
    customer: str,
    ordered_pallets: int,
    delivered_pallets: int,
    detention_hours: float,
    driver_note: str,
    signed_by: str,
    stained: bool = False,
) -> None:
    width, height = 900, 620
    img = Image.new("RGB", (width, height), (248, 245, 238))
    draw = ImageDraw.Draw(img)
    font = ImageFont.load_default()

    draw.rectangle([25, 25, width - 25, height - 25], outline=(40, 40, 40), width=2)
    draw.text((50, 45), "PROOF OF DELIVERY (POD) — FREIGHT MANIFEST", fill=(20, 20, 20), font=font)
    draw.text((50, 85), f"Order ID: {order_id}", fill=(20, 20, 20), font=font)
    draw.text((50, 115), f"Customer: {customer}", fill=(20, 20, 20), font=font)
    draw.text((50, 145), f"Ordered Pallets: {ordered_pallets} | Delivered Pallets: {delivered_pallets}", fill=(20, 20, 20), font=font)
    draw.text((50, 175), f"Reported Detention / Waiting Hours: {detention_hours} hrs", fill=(20, 20, 20), font=font)
    draw.text((50, 225), "Driver / Receiver Handwritten Notes:", fill=(20, 20, 20), font=font)
    draw.text((70, 255), driver_note, fill=(140, 25, 25) if stained else (25, 25, 120), font=font)
    draw.text((50, 340), f"Receiver Signature: {signed_by}", fill=(20, 20, 20), font=font)

    if stained:
        draw.ellipse([540, 190, 790, 430], outline=(150, 95, 45), width=6)
        draw.ellipse([555, 205, 775, 415], fill=(235, 212, 185))
        draw.text((575, 290), "COFFEE / SCUFF", fill=(120, 75, 35), font=font)
        draw.line([(60, 280), (480, 275)], fill=(140, 25, 25), width=2)

    out_path = POD_DIR / filename
    img.save(out_path)
    print(f"Generated POD image: {out_path.resolve()}")


def generate_pods() -> None:
    make_pod_image(
        filename="pod_clean_ORD-1001.png",
        order_id="ORD-1001",
        customer="Client A Logistics",
        ordered_pallets=10,
        delivered_pallets=10,
        detention_hours=1.0,
        driver_note="All 10 pallets delivered in good condition. Within free waiting window.",
        signed_by="T. Mokoena (Signed)",
        stained=False,
    )
    make_pod_image(
        filename="pod_exception_ORD-1002.png",
        order_id="ORD-1002",
        customer="Client A Logistics",
        ordered_pallets=10,
        delivered_pallets=8,
        detention_hours=4.5,
        driver_note="2 pallets refused/damaged at dock; 4.5 hrs waiting at gate.",
        signed_by="J. Pillay (Signed)",
        stained=True,
    )


if __name__ == "__main__":
    init_db()
    generate_pods()