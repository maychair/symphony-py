# Python 子集的工具核验

本页记录工具选型时的对照实验。已启用的检查以 [pyproject.toml](../pyproject.toml) 和 [Makefile](../Makefile) 为准。仓库环境为 Ruff 0.17.6、Pyright 1.1.414、Import Linter 2.17。另用独立的 CPython 3.12.3 环境试装 wemake-python-styleguide 1.9.0 与 Flake8 7.5.0，观察单条规则的实际诊断。wemake 只用于对照。

## 哪些工具能判定什么

| 用例 | 实际结果 | 对本项目的含义 |
|---|---|---|
| P0：比较直接调用 `eval(text)`、`exec(text)`、`__import__(text)`、`print(text)` | Ruff 的 S307 / S102 分别命中前两者。wemake 的 WPS421 同时报出以上四个调用。 | 识别动态执行时，窄规则能保留 CLI 的正常输出；禁止特定导入入口应另外声明。两条源代码匹配无法保证运行时不会间接调用。 |
| P0：在样例中加入 `class M(type)`、`class App(metaclass=M)`、三参数 `type(name, (), {})` | 上述调用规则均未报告。这些写法须分别辨认；Ruff 的 UP001/UP050 只针对多余的旧式/默认元类声明。 | 直接 API 调用、类声明和运行时构造是不同的检查目标。不要把移除多余元类的规则写成“禁止元类”。 |
| P1：`REGISTRY = {}` 与 `READERS = dict()` | WPS407 报前者，后者通过。它看模块级容器字面量等语法，不能证明谁修改了对象。 | 会误伤只读的映射表，也会漏掉动态构造的可变状态。需要核对所有权和写入点。 |
| P1：在函数中重新绑定全局名、在闭包中更新 `nonlocal`，另设空异常类体 `pass` | WPS420 在三个位置都报错，也匹配部分 `del`。Ruff PLW0603 匹配用 `global` 重绑名字；有效的 `nonlocal` 没有被这条规则命中。 | 使用 WPS420 会把状态所有权约束和无害的空类体绑在同一开关上。 |
| P1：把 `:=` 分别放进 `if`、顶层 `while` 条件和推导式过滤条件 | WPS332 只对样例里的 `if` 报错。 | 可表达这一种特定的位置策略；若目标是保留简单局部赋值或限制其他位置，还要单独界定。 |
| P2：设置 `--max-base-classes 1` 后声明带两个直接父类的类 | WPS215 报错。深达数层但每层只有一个直接父类的继承链超出该指标的判断范围。 | 直接父类个数可统计；它无法衡量继承链深度或抽象是否值得。仓库的 `RunStatus(str, Enum)` 会被算成双父类。 |
| P3：从单层筛选改成同一推导式中的两个 `if` 或三个 `for` | 默认阈值下，简单单层筛选通过；WPS307 报两个 `if`，WPS224 报三个 `for`。 | 规则能辨认结构。把两个简单条件拼成一个复杂布尔表达式也可通过 WPS307，仍要看可读性。 |
| 有限状态类型 | 将 `Literal["ready", "done"]` 只处理 ready 后传给 `assert_never`，Pyright 报 `reportArgumentType` 并指出剩余的 done。补上 done 后为零错误。 | 标签集合和形参类型须明确。这比检查代码里是否使用了某种分支语法更贴近接口契约。 |
| 依赖边界 | Import Linter 的 `forbidden` 契约拒绝 `core → helper → transport`；将入口替换为 `import_module("demo.transport")` 后同一契约通过。 | 可见的直接和间接 import 交给依赖图检查。装配入口的动态解析仍需独立约束和运行验证。 |

规则定义见 [Ruff](https://docs.astral.sh/ruff/rules/)、[wemake 的一致性规则](https://wemake-python-styleguide.readthedocs.io/en/latest/pages/usage/violations/consistency.html)、[最佳实践规则](https://wemake-python-styleguide.readthedocs.io/en/latest/pages/usage/violations/best_practices.html)、[复杂度规则](https://wemake-python-styleguide.readthedocs.io/en/latest/pages/usage/violations/complexity.html)、[Python 穷尽性检查](https://typing.python.org/en/latest/guides/unreachable.html)和 [Import Linter 的 forbidden 契约](https://import-linter.readthedocs.io/en/stable/contract_types/forbidden/)。

## 在现有代码上试跑 wemake

以下是本轮修改前在主干 `379f2a1` 加已有静态检查改动的检出中得到的**诊断条数**。生产包和测试分别扫描，构建钩子 `hatch_build.py` 未命中所选六条。仅 WPS215 将直接父类上限设为 1。

| 规则 | 生产包 | 测试 | 典型命中 |
|---|---:|---:|---|
| WPS215 | 1 | 0 | 字符串枚举 RunStatus |
| WPS332 | 6 | 0 | 获取原生对象后同时判断值 |
| WPS407 | 6 | 1 | 历史样本中的选项表和 tracker 标签映射 |
| WPS420 | 28 | 4 | 空类体、异常处理，以及信号处理中更新取消标志 |
| WPS421 | 2 | 0 | 两处 CLI 输出 |
| WPS430 | 33 | 20 | FastAPI 应用工厂内的路由回调、测试夹具 |

在安装了上述两个试验版本的独立环境中，可以按目录重跑：

```sh
flake8 --isolated --jobs 1 --select WPS215,WPS332,WPS407,WPS420,WPS421,WPS430 \
  --max-base-classes 1 symphony
```

逐条使用这些规则有解释成本。WPS421 与现有窄范围的 Ruff 检查重叠；WPS420、WPS430 等规则把确有状态或生命周期需求的回调和普通业务代码一并报告。引入另一套默认检查会迫使项目为这些合法路径设豁免。项目继续复用 Ruff、Pyright 与 Import Linter 各自负责的输入，保留 Flake8/wemake 的实验结果作为未启用规则的依据。
