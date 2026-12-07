# SunnyHome for Home Assistant

Connects Home Assistant to [SunnyHome](https://sunnyhome.cloud), the monitoring and automation
service for solar homes.

- **Live inverter data** every 10 s from a SolaX, Growatt, Solis or Sofar inverter read by
  [SolaX Modbus](https://github.com/wills106/homeassistant-solax-modbus), a GoodWe inverter read by
  the built-in GoodWe integration, or a Deye inverter read by
  [Solarman](https://github.com/davidrapan/ha-solarman).
- **Your devices on the SunnyHome dashboard**, and sensors for automation rules: only the switches,
  lights and sensors you tick.
- **Binary sensors and people** (door, window, motion and similar sensors, and whether a person is
  home or away) that you tick, read only.
- **Heat pumps and boilers** (thermostats and water heaters): their temperature and mode are read;
  the target temperature and mode can be set for the ones you tick for control.
- **Whole devices**: tick a Home Assistant device to share everything allowed of it at once, also the
  entities it gets later: switches, lights, binary sensors, heating and air conditioning (with
  humidity, presets and low and high targets), selects, numbers and numeric sensors. Disabled, hidden
  and diagnostic entities (except sensors) stay out. A whole device shares its control too: once you
  allow control in SunnyHome, it may switch, set and choose the device's controllable entities, only
  within the options and ranges the device reports. Devices of inverter, battery and energy
  integrations and devices the Energy dashboard uses are never offered.
- **Control only if you allow it**, with a safety stop: a device SunnyHome switched on is switched
  off again by Home Assistant if SunnyHome stops renewing it for 15 minutes, and a temperature,
  preset, option or number a SunnyHome rule changed is put back, unless you changed it by hand.
- **Outbound only.** Home Assistant connects out to SunnyHome over HTTPS; nothing is opened to the
  internet and no Home Assistant credentials are shared. Inverter settings are read; they change only through the three options below.
- **Battery and wallbox control only if you switch it on**: with the Inverter control option SunnyHome may set the battery mode of a SolaX inverter for a limited time, and with the Wallbox control option the charger's mode and current. Both are off until you tick them.
- **Inverter settings control only if you switch it on** (for example a GoodWe inverter): SunnyHome may hold the battery or keep it from discharging by changing lasting battery settings, such as the lowest charge, and Home Assistant puts your own values back when it stops. SunnyHome changes them only during a device check you start in SunnyHome and, once your inverter has passed that check, or you skipped it because SunnyHome already confirmed its model, while you also allow inverter control in SunnyHome. Off until you tick it.
- **History import**: once after pairing, the inverter's history that Home Assistant keeps (5-minute values for up to 10 days, hourly sums for up to a year) is sent to SunnyHome.

Requires Home Assistant 2025.1 or newer and a SunnyHome account.

## Install with HACS

[![Open your Home Assistant instance and open this repository in HACS.](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=Snyll&repository=ha-sunnyhome&category=integration)

Or by hand in HACS:

1. HACS → ⋮ → **Custom repositories**, add `https://github.com/Snyll/ha-sunnyhome` with type
   **Integration**.
2. Search for **SunnyHome**, open it and choose **Download**.
3. Restart Home Assistant.

HACS then offers each new version as an update.

## Install by hand

Copy `custom_components/sunnyhome` from the [latest release](https://github.com/Snyll/ha-sunnyhome/releases/latest)
into the `custom_components` folder of your Home Assistant configuration directory and restart
Home Assistant.

## Connect

1. In SunnyHome choose **Connect Home Assistant** and note the code (`XXXX-XXXX`, valid 10 minutes).
2. In Home Assistant open **Settings → Devices & services → Add integration → SunnyHome** and enter
   the code.
3. Under **Configure** tick whole devices, or the devices and sensors one by one and the ones
   SunnyHome may switch.

## Support

Report problems in [Issues](https://github.com/Snyll/ha-sunnyhome/issues) or write to
martin@sunnyhome.cloud.

## Licence

MIT, see [LICENSE](LICENSE).
