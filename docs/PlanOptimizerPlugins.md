# Plan Optimizer Plugins

## Overview

Mirroring Data-Juicer's [Operator Plugins](OperatorPlugins.md) mechanism, Data-Juicer supports pluggable **execution-plan optimizers** via Python [entry points](https://packaging.python.org/en/latest/specifications/entry-points/) (`data_juicer.plan_optimizers`) and optional local `plan_optimizer_paths`.

A `PlanOptimizer` transforms an instantiated operator list (`List[OP] -> List[OP]`) prior to execution, enabling external packages to implement custom plan-level optimizations—such as operator reordering, custom operator fusion/wrapping, or per-operator attribute tuning (`num_proc`, `num_cpus`, `batch_size`)—without forking Data-Juicer core.

Data-Juicer's existing built-in plan rewrites (`op_fusion` and `adaptive_batch_size`) are encapsulated in the built-in `DefaultPlanOptimizer`, registered under `"default"`. It runs when `plan_optimizer` is unset. In Ray mode, automatic parallelism resolution (`auto_op_parallelism` / `calculate_ray_np`) runs once on the **finalized** operator list after plan optimization, honoring any explicit `op.num_proc` set by plugins while resolving any remaining auto operators across the full final plan.

## Execution constraints for custom optimizers

Checkpoints record progress by recipe or operator position. A plugin can reorder or fuse operators differently on retry, causing a resumed job to skip work. Set `use_checkpoint: false` for the default executor. Partitioned Ray enables checkpoints by default, so explicitly set `checkpoint: {enabled: false}` or `checkpoint: {strategy: disabled}`. Use the built-in `default` optimizer for checkpoint recovery.

When Ray runs with `auto_op_parallelism: false`, give plugin-created operators a positive `num_proc` or another concurrency setting valid for their execution mode. An unresolved `-1` raises an error before execution.

With `strict_preflight` enabled, executors check the top-level operators in the final plan. Plugins that wrap several operators must validate their internal dependencies. DAG monitoring follows the optimized operator order.

## How It Works

When `data_juicer.core.optimizer` is imported, `load_plan_optimizer_plugins()` scans installed distributions for entry points under the `data_juicer.plan_optimizers` group and registers them in `PLAN_OPTIMIZERS`:

- **Automatic discovery**: once a plugin package is installed via `pip`, it can be selected by name in any recipe via `plan_optimizer: <name>`.
- **Fault isolation**: broken plugins emit a warning and are skipped without disrupting the pipeline.
- **Pass-through configuration**: arbitrary plugin parameters can be passed through `plan_optimizer_config` without modifying Data-Juicer's core config schema.
- **Ray worker distribution**: local `plan_optimizer_paths` are forwarded to Ray `runtime_env["py_modules"]` alongside `custom_operator_paths`, ensuring composite `OP` subclasses deserialize cleanly on Ray workers.

## Authoring a Plan Optimizer Plugin

### 1. Implement `PlanOptimizer`

```python
from typing import Any, List, Optional

from data_juicer.core.optimizer import (
    DefaultPlanOptimizer,
    PLAN_OPTIMIZERS,
    PlanOptimizationContext,
    PlanOptimizer,
)
from data_juicer.ops.base_op import OP


@PLAN_OPTIMIZERS.register_module("my_custom_optimizer")
class MyCustomPlanOptimizer(PlanOptimizer):
    def optimize(
        self,
        dataset: Optional[Any],
        operators: List[OP],
        context: PlanOptimizationContext,
    ) -> List[OP]:
        # Optional: compose with built-in DefaultPlanOptimizer
        ops = DefaultPlanOptimizer().optimize(dataset, operators, context)

        # Custom plan-level transformation (e.g. reorder, wrap/fuse, tune attributes)
        if "batch_size" in self.config:
            for op in ops:
                if op.is_batched_op():
                    op.batch_size = self.config["batch_size"]
        return ops
```

### 2. Declare the Entry Point in `pyproject.toml`

```toml
[project.entry-points."data_juicer.plan_optimizers"]
my_custom_optimizer = "my_optimizer_pkg:MyCustomPlanOptimizer"
```

### 3. Enable in a Recipe YAML

```yaml
executor_type: ray
plan_optimizer: my_custom_optimizer
plan_optimizer_config:
  batch_size: 128
```

For local development without installing a wheel, you can also load local files or package directories directly:

```yaml
plan_optimizer: my_custom_optimizer
plan_optimizer_paths:
  - /path/to/my_optimizer_pkg
plan_optimizer_config:
  batch_size: 128
```

> **Note (Ray modes):** In both `ray` and `ray_partitioned` executors, specify `plan_optimizer_paths` in the config/CLI before Ray starts so it is attached to the initial `runtime_env["py_modules"]`. When returning custom composite `OP` classes from a local plugin, pass a **package directory containing `__init__.py`** (rather than a bare `.py` file) so remote Ray workers deserialize the classes cleanly.
