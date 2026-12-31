# RuView External Demo — Step-by-Step Laptop Setup Guide

Use this guide on a **new Windows laptop** to install the project from GitHub, connect your two pre-flashed **ESP32-S3** boards (`Node 1` and `Node 2`), and launch the live dashboards.

> **Important:** Both ESP32-S3 boards are already flashed with RuView `v0.7.0` (`esp32-csi-node-4mb.bin`, display-less S3 build). You **do not** need to reflash the firmware tomorrow—you only need to update the Wi-Fi SSID, password, and laptop `target_ip` in NVS using `provision.py` (~5 seconds per board).

---

## 1. Prerequisites (Install on the New Laptop)

1. **Git for Windows:** <https://git-scm.com/download/win>
2. **Python 3.10+:** <https://www.python.org/downloads/>  
   - **Must check** `"Add python.exe to PATH"` during installation.
3. **USB Serial Driver (if COM ports don't appear in Device Manager):**  
   - Your boards use **WCH CH343** (`USB-Enhanced-SERIAL CH343`). If Windows doesn't auto-install it, install the CH343 Windows driver from WCH (`CH343SER.EXE`).

---

## 2. Clone from GitHub & Install Dependencies

Open **PowerShell** or **Command Prompt** on the new laptop and run:

```powershell
git clone https://github.com/Sarthak210905/RuView-External.git
cd RuView-External
pip install websockets pyserial esptool esp-idf-nvs-partition-gen
```

---

## 3. Set Up Wi-Fi / Hotspot (Recommended: Fixed IP `192.168.137.1`)

ESP32-S3 only connects to **2.4 GHz Wi-Fi** (not 5 GHz).

### Option A (Recommended): Windows Mobile Hotspot on the Laptop (Fixed IP)
Windows Mobile Hotspot always keeps the laptop's IP fixed at **`192.168.137.1`**, even if you turn it off and on again.

1. Connect your phone to the laptop via USB cable and enable **USB Tethering** (or connect the laptop to any available Wi-Fi so Windows lets you turn on Mobile Hotspot).
2. Open **Settings → Network & internet → Mobile hotspot**:
   - Turn **Mobile hotspot** **ON**.
   - Click **Edit** → set **Network band** to **2.4 GHz** (mandatory for ESP32-S3).
   - Set a simple **Network name (SSID)** and **Password** (or reuse the same SSID/password you already used), and keep **Power saving** **OFF**.
3. Your laptop's target IP is **`192.168.137.1`**.

### Option B: Phone Hotspot Directly
1. Turn ON your phone's hotspot and set AP Band to **2.4 GHz**.
2. Connect the laptop to that phone hotspot.
3. Run `ipconfig` in PowerShell and copy the **IPv4 Address** under `Wireless LAN adapter Wi-Fi` (for example `172.20.10.2` or `192.168.x.x`). Use that IP as `--target-ip` in Step 4.

---

## 4. Provision Both ESP32-S3 Boards (No Reflash Needed)

1. Plug **both ESP32-S3 boards** into the laptop via USB (using the UART/COM port on the board).
2. Find the two COM port numbers in **Device Manager → Ports (COM & LPT)** (or run):
   ```powershell
   python -m serial.tools.list_ports
   ```
   Suppose the two ports are `COM5` and `COM6` (replace with your actual COM ports):
3. Run `provision.py` once for each board (replace `<SSID>`, `<PASSWORD>`, and `<TARGET_IP>`):
   ```powershell
   python firmware/esp32-csi-node/provision.py --chip esp32s3 --port COM5 --node-id 1 --ssid "<SSID>" --password "<PASSWORD>" --target-ip 192.168.137.1 --target-port 5005
   python firmware/esp32-csi-node/provision.py --chip esp32s3 --port COM6 --node-id 2 --ssid "<SSID>" --password "<PASSWORD>" --target-ip 192.168.137.1 --target-port 5005
   ```
   *(Each board takes ~3 seconds and automatically resets after writing NVS.)*

---

## 5. Run the Live Dashboard

Double-click **`run_on_laptop.bat`** or run from PowerShell inside the repo folder:

```powershell
python run_live_viewer.py
```

- When **Windows Defender Firewall** prompts for Python access, check **both Private and Public networks** and click **Allow access** (required so UDP port `5005` receives packets from the ESP32 nodes).
- Open in your browser:
  - **Live RF Radar & Tracking:** <http://localhost:3000>
  - **3D Sensing Observatory:** <http://localhost:3000/ui/observatory.html>
  - **Dual-Modal Pose Fusion:** <http://localhost:3000/ui/pose-fusion.html>
- **First Step During Demo:** Leave the room empty for a few seconds and click **Calibrate Room** in the dashboard so the empty-room variance baseline settles before walking/fall tests.

---

## 6. Quick Troubleshooting

| Symptom | Fix |
|---|---|
| `FPS = 0` / no data on dashboard | Confirm hotspot band is **2.4 GHz**; verify `ipconfig` laptop IP matches `--target-ip`; allow UDP `5005` in Windows Firewall. |
| Boards don't show up as COM ports | Use a **data-capable USB cable** (not charge-only) and install the WCH CH343 driver if needed. |
| Only one node updates | Make sure one board was provisioned with `--node-id 1` and the other with `--node-id 2`. |
| Check what a board is doing | Open serial at 115200 baud (`python -m serial.tools.miniterm COM5 115200`) and press RST to confirm `Got IP` and `CSI streaming active`. |

### Optional: Full Firmware Reflash (Only If Needed)
If you ever need to reflash a fresh/blank ESP32-S3 board from scratch:
```powershell
python -m esptool --chip esp32s3 --port COM5 --baud 460800 write-flash --flash-mode dio --flash-size 4MB `
  0x0     firmware/esp32-csi-node/release_bins/bootloader.bin `
  0x8000  firmware/esp32-csi-node/release_bins/partition-table-4mb.bin `
  0xf000  firmware/esp32-csi-node/release_bins/ota_data_initial.bin `
  0x20000 firmware/esp32-csi-node/release_bins/esp32-csi-node-4mb.bin
```
