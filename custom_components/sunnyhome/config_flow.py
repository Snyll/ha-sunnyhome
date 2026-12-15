"""Config flow: pair this Home Assistant with a SunnyHome account using a one-time code."""

from __future__ import annotations

import logging
from types import SimpleNamespace
from collections.abc import Mapping
from typing import Any

import aiohttp
import voluptuous as vol

from homeassistant.config_entries import ConfigEntry, ConfigFlow, ConfigFlowResult, OptionsFlow
from homeassistant.const import CONF_CODE, CONF_TOKEN, CONF_URL
from homeassistant.core import callback
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import translation
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.selector import (
    EntitySelector,
    EntitySelectorConfig,
    SelectOptionDict,
    SelectSelector,
    SelectSelectorConfig,
    SelectSelectorMode,
)

from . import (
    binary_shareable, device_choices, entry_shape, heat_controllable, heat_shareable, instance_key, inverter_entries, link_inverter, oldest_entry, path_held, path_open, TITLE, other_wallbox_ids, payload, person_shareable, sensor_shareable,
    settings_inverter, settings_runner, settings_timings, shareable, sibling_ids, siblings, solax_charger, solax_remote, unshared_entries,
)
from .const import (
    CONF_BINARY, CONF_CONTROL, CONF_DEVICES, CONF_ENTITIES, CONF_HEAT, CONF_HUB, CONF_INVERTER, CONF_LINK_ID, CONF_OTHER_WALLBOX, CONF_OW_CURRENT, CONF_OW_ENERGY, CONF_OW_POWER,
    CONF_BACKUP_LOADS, CONF_OW_STATUS, CONF_OW_SWITCH, CONF_PEOPLE, CONF_SENSORS, CONF_SETTINGS_CONTROL, CONF_WALLBOX, DEFAULT_URL, DOMAIN, OW_FIELDS, OW_KEYS,
)

_LOGGER = logging.getLogger(__name__)
_PAIR_ERRORS = {401: "pairing_invalid", 409: "link_limit"}
USER_SCHEMA = vol.Schema({vol.Required(CONF_URL, default=DEFAULT_URL): str, vol.Required(CONF_CODE): str})
CODE_SCHEMA = vol.Schema({vol.Required(CONF_CODE): str})
# HOME-002: the options hint, shown only beside another running entry, so it is filled into the init description's {hint}; it is kept under
# options.abort because hassfest accepts free keys there (a data_description key must name a form field)
HINT = f"component.{DOMAIN}.options.abort.siblings_hint"


class SunnyHomeConfigFlow(ConfigFlow, domain=DOMAIN):
    """Pair with SunnyHome; reauth pairs again with a new code."""

    VERSION = 1

    @staticmethod
    @callback
    def async_get_options_flow(config_entry: ConfigEntry) -> OptionsFlow:
        return SunnyHomeOptionsFlow()

    async def async_step_user(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        if user_input is not None:
            url = user_input[CONF_URL].strip().rstrip("/")
            if not payload.valid_base_url(url):
                errors[CONF_URL] = "invalid_url"
            elif paired := await self._pair(url, user_input[CONF_CODE], errors):
                link_id, token = paired
                await self.async_set_unique_id(link_id)
                self._abort_if_unique_id_configured()
                return self.async_create_entry(
                    title=TITLE, data={CONF_URL: url, CONF_LINK_ID: link_id, CONF_TOKEN: token}
                )
        return self.async_show_form(
            step_id="user", data_schema=self.add_suggested_values_to_schema(USER_SCHEMA, user_input), errors=errors
        )

    async def async_step_reauth(self, entry_data: Mapping[str, Any]) -> ConfigFlowResult:
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        if user_input is not None:
            entry = self._get_reauth_entry()
            if paired := await self._pair(entry.data[CONF_URL], user_input[CONF_CODE], errors):
                link_id, token = paired
                # The entry's update listener reloads it (async_update_reload_and_abort refuses update listeners).
                self.hass.config_entries.async_update_entry(
                    entry, unique_id=link_id, data={**entry.data, CONF_LINK_ID: link_id, CONF_TOKEN: token}
                )
                return self.async_abort(reason="reauth_successful")
        return self.async_show_form(step_id="reauth_confirm", data_schema=CODE_SCHEMA, errors=errors)

    async def _pair(self, url: str, raw_code: str, errors: dict[str, str]) -> tuple[str, str] | None:
        """POST /api/ha/v1/pair; return (link_id, token) or fill errors. Never logs the code or token."""
        code = payload.normalize_code(raw_code)
        if code is None:
            errors[CONF_CODE] = "invalid_code"
            return None
        name = "".join(c for c in self.hass.config.location_name if c.isprintable())[:64] or "Home Assistant"
        body = {"code": code, "instanceName": name}
        if instance := await instance_key(self.hass):  # HOME-010: groups this Home Assistant's entries; a server before HOME-010 refuses the key (422), so the backend deploys first (docs/59 §7.4)
            body["instanceId"] = instance
        try:
            async with async_get_clientsession(self.hass).post(
                f"{url}/api/ha/v1/pair",
                json=body,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status == 200:
                    body = await resp.json()
                    return str(body["linkId"]), str(body["token"])
                _LOGGER.debug("Pairing answered HTTP %s", resp.status)
                errors["base"] = _PAIR_ERRORS.get(resp.status, "cannot_connect")
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, TypeError) as err:
            _LOGGER.debug("Pairing failed: %s", type(err).__name__)
            errors["base"] = "cannot_connect"
        return None


class SunnyHomeOptionsFlow(OptionsFlow):
    """Choose the switches and lights shared with SunnyHome, the subset it may control, the sensors it may read and (HA-012) the binary sensors
    and people it may see and (HA-013) the heat pumps and boilers it may read; none by default. HA-021: whole devices, shared with their control (D2)."""

    _asked = False  # HA-029: whether the inverter step ran in this flow, and what it picked
    _hub: str | None = None

    def _hub_needed(self) -> bool:
        """HA-027: whether this entry must pick its inverter: several inverters, a gone pick (review P2-3), or HA-028 the single inverter belongs to
        another entry (the step then says it is taken)."""
        hubs = {hub.entry_id for _, hub in inverter_entries(self.hass)}
        picked = self.config_entry.options.get(CONF_HUB)
        return len(hubs) > 1 or bool(picked and picked not in hubs) or bool(hubs and link_inverter(self.hass, self.config_entry) is None)

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        errors: dict[str, str] = {}
        # LIMIT-011: the id rule and the caps of this entry's running pusher (its server's, once it answered); 64 and 32 for the 0.19.0 shape or an
        # entry that is not running. The same values go into the texts.
        caps, (most, most_sensors) = entry_shape(self.hass, self.config_entry)
        if user_input is None and not self._asked and self._hub_needed():  # HA-029: the inverter comes first, where the repair issue sends the user
            return await self.async_step_hub()
        if user_input is not None:
            chosen = user_input.get(CONF_ENTITIES, [])
            control = user_input.get(CONF_CONTROL, [])
            sensors = user_input.get(CONF_SENSORS, [])
            binary = user_input.get(CONF_BINARY, [])
            people = user_input.get(CONF_PEOPLE, [])
            heat = user_input.get(CONF_HEAT, [])
            devices = user_input.get(CONF_DEVICES, [])
            choices = {device_id: ents for device_id, _, ents in device_choices(self.hass, other_wallbox_ids(self.config_entry.options), caps)}
            expanded = {ent.entity_id for device_id in devices for ent in choices.get(device_id, ())}
            device_sensors = {entity_id for entity_id in expanded if entity_id.startswith("sensor.")}
            if len(chosen) + len(binary) + len(people) + len(heat) > most:  # HA-012, HA-013: one cap for all four lists
                errors[CONF_ENTITIES] = errors[CONF_BINARY] = errors[CONF_PEOPLE] = errors[CONF_HEAT] = "too_many"
            elif not set(control) <= set(chosen) | set(heat):  # also keeps the control list within that cap (HA-014: a heat entity may be ticked too)
                errors[CONF_CONTROL] = "control_not_shared"
            elif len(sensors) > most_sensors:
                errors[CONF_SENSORS] = "too_many_sensors"
            elif not set(devices) <= choices.keys():  # HA-021: a device of an energy integration or the Energy dashboard, or one that is gone
                errors[CONF_DEVICES] = "device_not_shareable"
            elif (len(set(chosen + binary + people + heat) | (expanded - device_sensors)) > caps.entities
                  or len(set(sensors) | device_sensors) > caps.sensors):  # HA-021: what the devices expand to, against the raised caps
                errors[CONF_DEVICES] = "too_many_device_entities"
            else:
                self._data = {CONF_ENTITIES: chosen, CONF_CONTROL: control, CONF_SENSORS: sensors, CONF_BINARY: binary, CONF_PEOPLE: people, CONF_HEAT: heat,
                              CONF_DEVICES: devices, CONF_HUB: self._hub if self._asked else self.config_entry.options.get(CONF_HUB)}  # HA-027: kept while not asked
                return await self._inverter_or_wallbox()
        excluded = unshared_entries(self.hass)  # DEYE-003: a Deye entry's entities are never offered
        options = self._options(lambda ent: shareable(ent, excluded))
        sensor_options = self._options(lambda ent: sensor_shareable(ent, excluded, caps))
        binary_options = self._options(lambda ent: binary_shareable(ent, excluded, caps))
        people_options = self._options(lambda ent: person_shareable(ent, caps))
        heat_options = self._options(lambda ent: heat_shareable(ent, excluded, caps))
        # PLAN-031 integration: a heat entity without a target is not offered for control (HA-021, D7: one with a low and a high target is)
        control_options = options + [o for o in heat_options if heat_controllable(self.hass.states.get(o["value"]))]
        device_options = [SelectOptionDict(value=device_id, label=label) for device_id, label, _ in device_choices(self.hass, other_wallbox_ids(self.config_entry.options), caps)]
        # HA-021: whole devices first; HA-014: the control list
        offered = {CONF_DEVICES: device_options, CONF_ENTITIES: options, CONF_CONTROL: control_options, CONF_SENSORS: sensor_options, CONF_BINARY: binary_options,
                   CONF_PEOPLE: people_options, CONF_HEAT: heat_options}
        hint = ""
        if siblings(self.hass, self.config_entry):  # HOME-002: what another running entry shares is not offered; this entry's own ticks stay
            taken = sibling_ids(self.hass, self.config_entry)
            own = {e for key in offered for e in (user_input or self.config_entry.options).get(key, [])}
            device_ents = {device_id: ents for device_id, _, ents in device_choices(self.hass, other_wallbox_ids(self.config_entry.options), caps)}
            free = lambda value: value in own or (value not in taken and not any(e.entity_id in taken for e in device_ents.get(value, ())))  # noqa: E731
            offered = {key: [o for o in listed if free(o["value"])] for key, listed in offered.items()}
            texts = await translation.async_get_translations(self.hass, self.hass.config.language, "options", [DOMAIN])
            hint = texts.get(HINT, "")
        # A ticked device that is gone or no longer shareable would fail the selector's validation.
        current = {
            key: [e for e in (user_input or self.config_entry.options).get(key, []) if e in {o["value"] for o in listed}]
            for key, listed in offered.items()
        }
        # each a list of what may be shared (an excluded device or entity is never offered)
        schema = vol.Schema({vol.Optional(key): SelectSelector(SelectSelectorConfig(options=listed, multiple=True, mode=SelectSelectorMode.LIST))
                             for key, listed in offered.items()})
        return self.async_show_form(
            step_id="init", data_schema=self.add_suggested_values_to_schema(schema, current), errors=errors,
            description_placeholders={"hint": hint, "most": str(most), "most_sensors": str(most_sensors), "entities": str(caps.entities), "sensors": str(caps.sensors)},
        )

    async def async_step_hub(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """HA-027: with several inverter entries, the one this SunnyHome entry reads (one per entry; another inverter needs another entry)."""
        errors: dict[str, str] = {}
        others = self.hass.config_entries.async_entries(DOMAIN)
        # HA-028: an inverter another entry reads, by its pick or as the single inverter of the first entry without one
        taken = {found[1].entry_id for entry in others if entry.entry_id != self.config_entry.entry_id and (found := link_inverter(self.hass, entry))}
        hubs = [hub for _, hub in inverter_entries(self.hass)]
        if user_input is not None:
            picked = user_input.get(CONF_HUB) or None
            if picked in taken:
                errors[CONF_HUB] = "inverter_taken"
            else:
                self._hub, self._asked = picked, True
                return await self.async_step_init()  # HA-029: then the shared devices
        options = [SelectOptionDict(value=hub.entry_id, label=f"{hub.title} ({hub.domain})") for hub in hubs]
        schema = vol.Schema({vol.Optional(CONF_HUB): SelectSelector(SelectSelectorConfig(options=options, mode=SelectSelectorMode.LIST))})
        current = {CONF_HUB: picked} if (picked := (user_input or self.config_entry.options).get(CONF_HUB)) in {o["value"] for o in options} else {}
        return self.async_show_form(step_id="hub", data_schema=self.add_suggested_values_to_schema(schema, current), errors=errors)

    def _unsaved(self) -> SimpleNamespace:
        """HA-027: this entry with the options of this flow so far (the inverter it will read)."""
        return SimpleNamespace(entry_id=self.config_entry.entry_id, options={**self.config_entry.options, **self._data})

    async def _inverter_or_wallbox(self) -> ConfigFlowResult:
        """BAT-008: the inverter-control step only when this entry's hub has all four entities (HOME-021: on an open path); else the option is off."""
        unsaved = self._unsaved()
        if path_held(self.hass, unsaved) and not path_open(self.hass, unsaved):  # HOME-021: not offered now (a restart, the switch off): the stored choice stays
            self._data[CONF_INVERTER] = bool(self.config_entry.options.get(CONF_INVERTER))
            return await self._settings_or_wallbox()
        if not path_open(self.hass, unsaved) or solax_remote(self.hass, unsaved) is None:  # HA-028, HOME-021: only the inverter this entry will read
            self._data[CONF_INVERTER] = False
            return await self._settings_or_wallbox()
        return await self.async_step_inverter()

    async def async_step_inverter(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """BAT-008: the separate inverter-control opt-in, off by default, with its own warning."""
        if user_input is not None:
            self._data[CONF_INVERTER] = bool(user_input.get(CONF_INVERTER))
            return await self._settings_or_wallbox()
        schema = vol.Schema({vol.Required(CONF_INVERTER, default=bool(self.config_entry.options.get(CONF_INVERTER))): bool})
        return self.async_show_form(step_id="inverter", data_schema=schema)

    async def _settings_or_wallbox(self) -> ConfigFlowResult:
        """DEYE-013: the settings-control step only when the inverter this entry reads (HA-027) has a profile with a settingsControl binding; else the
        option is off."""
        if settings_inverter(self.hass, self._unsaved()) is None:
            self._data[CONF_SETTINGS_CONTROL] = False
            return await self._wallbox_or_done()
        return await self.async_step_settings_control()

    async def async_step_settings_control(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """DEYE-013: the persistent-settings opt-in, off by default, with its own warning; the backup-loads answer is required (D3: only "no" lets writes go)."""
        if user_input is not None:
            if user_input.get(CONF_SETTINGS_CONTROL) and user_input.get(CONF_BACKUP_LOADS) not in ("yes", "no"):
                return self.async_show_form(step_id="settings_control", data_schema=self._settings_schema(), errors={CONF_BACKUP_LOADS: "backup_loads_required"},
                                            description_placeholders=self._settings_numbers())
            self._data[CONF_SETTINGS_CONTROL] = bool(user_input.get(CONF_SETTINGS_CONTROL))
            self._data[CONF_BACKUP_LOADS] = user_input.get(CONF_BACKUP_LOADS)
            return await self._wallbox_or_done()
        return self.async_show_form(step_id="settings_control", data_schema=self._settings_schema(), description_placeholders=self._settings_numbers())

    def _settings_numbers(self) -> dict[str, str]:
        """DEYE-030: the warning's numbers from their one definition: the family's daily write budget per setting and the server's restore
        tries (a dash before SunnyHome has sent them)."""
        found = settings_inverter(self.hass, self._unsaved())
        b = settings_runner.binding_of(found[0]) if found else None
        timings = settings_timings(self.hass, self.config_entry)
        return {"changes": str(b.capability("writeBudgetPerRegisterPerDay")) if b else "–",
                "tries": str(len(timings["restoreTryMinutes"])) if timings else "–"}

    def _settings_schema(self) -> vol.Schema:
        options = self.config_entry.options
        return vol.Schema({
            vol.Required(CONF_SETTINGS_CONTROL, default=bool(options.get(CONF_SETTINGS_CONTROL))): bool,
            vol.Optional(CONF_BACKUP_LOADS, **({"default": options[CONF_BACKUP_LOADS]} if options.get(CONF_BACKUP_LOADS) in ("yes", "no") else {})): vol.In(["yes", "no"]),
        })

    async def _wallbox_or_done(self) -> ConfigFlowResult:
        """EV-004: the Wallbox control step only with one EV-charger hub that has its three selects; else the option is off.
        WALLBOX-005: the Other wallbox step follows either way."""
        if solax_charger(self.hass) is None or not oldest_entry(self.hass, self.config_entry):  # HA-027 review P2-4: the entry that posts it
            self._data[CONF_WALLBOX] = False
            return await self.async_step_other_wallbox()
        return await self.async_step_wallbox()

    async def async_step_wallbox(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """EV-004: the separate wallbox-control opt-in, off by default, with its own warning."""
        if user_input is not None:
            self._data[CONF_WALLBOX] = bool(user_input.get(CONF_WALLBOX))
            return await self.async_step_other_wallbox()
        schema = vol.Schema({vol.Required(CONF_WALLBOX, default=bool(self.config_entry.options.get(CONF_WALLBOX))): bool})
        return self.async_show_form(step_id="wallbox", data_schema=schema)

    async def async_step_other_wallbox(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        """WALLBOX-005: another charger: its power sensor and current number (A) are required together (both empty: none), a switch, a session
        energy sensor and a status sensor are optional, and the control opt-in is off by default with its own warning."""
        errors: dict[str, str] = {}
        if user_input is not None:
            values = {key: user_input.get(key) or None for key in OW_KEYS}
            number = self.hass.states.get(values[CONF_OW_CURRENT]) if values[CONF_OW_CURRENT] else None
            bad = payload.other_wallbox_error(values[CONF_OW_POWER], values[CONF_OW_CURRENT], number.attributes if number else None)
            if bad:
                errors[CONF_OW_POWER if bad[0] == "power" else CONF_OW_CURRENT] = bad[1]
            else:
                chosen = {key: value for key, value in values.items() if value and values[CONF_OW_POWER]}  # none without a wallbox
                return self.async_create_entry(data={**self._data, **chosen, CONF_OTHER_WALLBOX: bool(chosen and user_input.get(CONF_OTHER_WALLBOX))})
        current = user_input or self.config_entry.options
        # HOME-002: an entity another running entry shares is not offered, unless this entry has it already
        taken = sorted(sibling_ids(self.hass, self.config_entry) - {current.get(key) for key in OW_KEYS})
        schema = vol.Schema({
            **{vol.Optional(key): EntitySelector(EntitySelectorConfig(**config, **({"exclude_entities": taken} if taken else {})))
               for key, config in OW_FIELDS.items()},
            vol.Required(CONF_OTHER_WALLBOX, default=bool(self.config_entry.options.get(CONF_OTHER_WALLBOX))): bool,
        })
        return self.async_show_form(
            step_id="other_wallbox", data_schema=self.add_suggested_values_to_schema(schema, {key: current[key] for key in OW_KEYS if current.get(key)}),
            errors=errors,
        )

    def _options(self, rule) -> list[SelectOptionDict]:
        """The registry entities the rule allows, labelled "name (entity id)" and sorted by label."""
        return sorted(
            (
                SelectOptionDict(value=ent.entity_id, label=f"{self._name(ent)} ({ent.entity_id})")
                for ent in er.async_get(self.hass).entities.values()
                if rule(ent)
            ),
            key=lambda option: option["label"].casefold(),
        )

    def _name(self, ent: er.RegistryEntry) -> str:
        state = self.hass.states.get(ent.entity_id)
        return state.name if state else ent.name or ent.original_name or ent.entity_id
