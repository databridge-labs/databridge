"""Type-checked registry shared by sources and destinations."""

from collections.abc import Callable

from databridge.config import ConnectorConfig
from databridge.exceptions import ConfigurationError


class Registry[Product]:
    """Create connectors from validated configuration, by configured type."""

    kind = "Connector"

    def __init__(self) -> None:
        self._factories: dict[str, Callable[[ConnectorConfig], Product]] = {}

    def register[Config: ConnectorConfig](
        self,
        name: str,
        config_type: type[Config],
        factory: Callable[[Config], Product],
    ) -> None:
        if name in self._factories:
            raise ConfigurationError(f"{self.kind} connector is already registered.")

        def checked(config: ConnectorConfig) -> Product:
            if not isinstance(config, config_type):
                raise ConfigurationError(
                    f"{self.kind} configuration type does not match."
                )
            return factory(config)

        self._factories[name] = checked

    def create(self, config: ConnectorConfig) -> Product:
        factory = self._factories.get(config.type)
        if factory is None:
            raise ConfigurationError(f"{self.kind} connector is not registered.")
        return factory(config)
