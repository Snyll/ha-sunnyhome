"""Constants of the SunnyHome integration."""

DOMAIN = "sunnyhome"
VERSION = "0.38.0"  # manifest.json's version, sent on every claim (RA-004; HA-014: SunnyHome sends heat commands only to 0.16.0 or later; WALLBOX-005: set_current only to 0.17.0 or later; HA-017: fan / swing commands only for lists a 0.19.0+ component reported; HA-021: select, number, preset and range commands only to 0.20.0 or later; 0.20.1: energy in after_dependencies for hassfest; 0.20.2: a cancel answers not_controllable when nothing was put back; 0.21.0: HA-022 sends the SolaX BMS readings; 0.21.1: not the unrounded cell voltage difference; 0.22.0: meter 2 power, turned on like e_charge_today; 0.22.1: bounded inverter keepalive; 0.22.2: owner reset with physical proof; 0.23.0: inverter power up to 30000 W, SunnyHome sends above 1500 W only to 0.23.0 or later; 0.25.0: DIV-009 a 0-100 number as a diverter, zeroAtEnd, SunnyHome sends such a level only to 0.25.0 or later; 0.27.0: HA-023 sends the SolaX battery capacities; 0.27.1: only SunnyHome's own JSON 404 stops claims for an hour, a proxy 404 during a deploy is retried; 0.28.0: PAR-019 imports the history before pairing from the recorder once SunnyHome's states answer carries "history":1; 0.28.1: GoodWe sends the grid meter's lifetime import and export (meter_e_total_imp/exp) in place of e_day_imp/exp; 0.28.2: HA-027 with several inverter entries each SunnyHome entry reads the one picked in its options, the first entry alone sends the SolaX EV charger; 0.28.3: HA-028 only running entries count, the single inverter goes to the first running entry without a pick, a Wallbox control left on a later entry raises a repair issue; 0.28.4: HA-029 the inverter pick is the first options step; 0.28.5: HA-030 an entry with a picked inverter is titled after it; 0.29.0: DEYE-013 the settings controller for a profile with a settingsControl binding, SunnyHome sends settings ops only to 0.29.0 or later; 0.30.0: DEYE-023 the Time of Use program (window ops, the midnight write, the owner's program snapshot and restore, the inverter clock check), SunnyHome sends settings ops only to 0.30.0 or later (0.29.0 was never published); 0.30.1: HOME-013 the add flow says to add SunnyHome once for each inverter; 0.31.0: HOME-002 the options do not offer what another running entry shares, a duplicate tick raises a repair issue and keeps posting; 0.32.0: HOME-010 the hashed instance id at pairing and on every post; 0.34.0: HOME-021 inverter control follows each entry's linked inverter, a path held back by the single-inverter gate opens only while SunnyHome offers it ("controlPath":1), a restore drops a pending Deye program on an idle device; 0.33.0 is HOME-001's; 0.35.0: HA-031 a lease end never turns off or cancels a lease granted while it waited (ASTRA review P2); 0.36.0: GWCTL-003 a GoodWe inverter's settings are read and, with the settings-control switch, written through the goodwe integration's own entities (the entity transport), the settings-control options text no longer names one brand's settings; 0.37.0: GWCTL-009..012 the restore repair issue with the owner's own values and a left mirror, an unreadable restore raises it, a half-applied hold is put back, values compare by value and the backup-load reading must stay zero; HA-034 an out-of-range command length is refused; INVF-018 an owed export limit restore runs with the inverter option off ("limitRestore":1); 0.38.0: LIMIT-011 the caps and the entity id length come from the states answer's "caps", so sensors with ids up to the server's length are shared and the ticked lists follow the server's caps)
DEFAULT_URL = "https://sunnyhome.cloud"
CONF_LINK_ID = "link_id"
CONF_ENTITIES = "entities"
CONF_CONTROL = "control"
CONF_SENSORS = "sensors"
CONF_BINARY = "binary_sensors"  # HA-012
CONF_PEOPLE = "people"  # HA-012
CONF_HEAT = "heat"  # HA-013: climate and water_heater entities
CONF_DEVICES = "devices"  # HA-021: whole HA devices (device registry ids), shared with their control (D2)
CONF_INVERTER = "inverter_control"
CONF_HUB = "inverter_entry"  # HA-027: the inverter integration entry this SunnyHome entry reads when Home Assistant has several
CONF_WALLBOX = "wallbox_control"  # EV-004
CONF_SETTINGS_CONTROL = "settings_control"  # DEYE-013: the persistent-settings opt-in (its own consent, not the timed-mode one)
CONF_BACKUP_LOADS = "backup_loads"  # DEYE-013 (D3): "yes" or "no"; only "no" lets settings writes go
# WALLBOX-005: the Other wallbox options (a charger's power sensor and current number are required together)
CONF_OW_POWER = "other_wallbox_power"
CONF_OW_CURRENT = "other_wallbox_current"
CONF_OW_SWITCH = "other_wallbox_switch"
CONF_OW_ENERGY = "other_wallbox_energy"
CONF_OW_STATUS = "other_wallbox_status"
CONF_OTHER_WALLBOX = "other_wallbox_control"  # the control opt-in
# WALLBOX-005: the Other wallbox entity options with the entity selector settings that offer each its own kind of entity (HOME-002: defined once)
OW_FIELDS = {
    CONF_OW_POWER: {"domain": "sensor", "device_class": "power"},
    CONF_OW_CURRENT: {"domain": "number"},
    CONF_OW_SWITCH: {"domain": "switch"},
    CONF_OW_ENERGY: {"domain": "sensor", "device_class": "energy"},
    CONF_OW_STATUS: {"domain": "sensor"},
}
OW_KEYS = tuple(OW_FIELDS)
# HOME-002: the entity lists one SunnyHome entry ticks to share; with whole devices and the Other wallbox, each is posted by one running entry only.
# People are left out on purpose: presence is the home's, never counted or controlled, and every inverter's rules may need it.
SHARE_KEYS = (CONF_ENTITIES, CONF_BINARY, CONF_HEAT, CONF_SENSORS)
