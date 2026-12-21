from kehrnel.engine.core.runtime import StrategyRuntime
from kehrnel.engine.core.registry import FileActivationRegistry
from pathlib import Path


def test_runtime_invalidate_env_cache_dict_only(tmp_path: Path):
    rt = StrategyRuntime(FileActivationRegistry(tmp_path / "reg.json"))
    env = "env1"
    adapters = {"x": 1}
    rt._env_cache[env] = {
        "dict_cache": {"codes": {"a": 1}},
        "adapters_by_loop": {(None, ""): {"adapters": adapters, "loop": None}},
    }
    rt.invalidate_env_cache(env, dict_only=True)
    assert rt._env_cache[env]["dict_cache"] == {}
    assert rt._env_cache[env]["adapters_by_loop"][(None, "")]["adapters"] is adapters
