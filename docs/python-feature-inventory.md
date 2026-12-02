# Python 子集的存量样本

基线为 `379f2a1` 加入已有会话契约类型检查后、本轮子集规则实施前的工作树。解释器最低版本为 Python 3.12。使用 CPython 3.12 的 `ast.parse` 分别扫描 `symphony/**/*.py`（39 文件）、`tests/**/*.py`（20 文件，含静态会话样例）与根目录的 `hatch_build.py`（1 文件）。下表均为源码出现次数，包括局部定义，字符串内嵌的脚本不参与计数。零表示该写法未出现；动态行为无法通过拼写计数穷尽。这些数量用于选择规则，不是后续修改的配额。

| 特性及计数单位 | 生产 | 测试 | 构建钩子 | 具体用途或解释 |
|---|---:|---:|---:|---|
| P0　调用 `eval`、`exec`、`__import__` | 0 | 0 | 0 | 按调用名末段检索；不解析别名、字符串或外部进程。 |
| `import_module` 调用 | 1 | 0 | 0 | [ExecutionBinding.load](../symphony/execution_adapter.py) 在配置边界加载类，紧接着验证基类；这是部署适配器的实际入口。 |
| 显式 `metaclass=`／三位置参数 `type(...)`／自定义描述符方法 | 均 0 | 均 0 | 均 0 | 描述符按定义 `__get__`、`__set__`、`__delete__` 计。继承第三方元类的模型不计作自定义元类。 |
| `setattr`／`delattr` 调用 | 0／0 | 3／0 | 0／0 | 测试使用 pytest 替身。对象属性赋值可能是正常装配或 monkey patch；仅靠统计无法区分。例如 [Runtime](../symphony/runtime.py) 给平台注入已声明的回调。 |
| `getattr`／`hasattr` 调用 | 27／4 | 0／0 | 0／0 | 其中 6 个 `getattr` 的属性名不是 AST 常量。包括读取配置指定的适配器类、拼接钩子名、按声明的字段比较前后观察值；需要分别判断。 |
| 被装饰的函数／异步函数 | 76 | 69 | 0 | 同一函数只计一次。生产代码包含 FastAPI 路由、抽象接口、Pydantic 校验器、上下文管理器与属性。 |
| 除 `__init__` 外的自定义双下划线方法 | 0 | 0 | 0 | `__init__` 分别有 33／2／0 个。另有 1 处显式 [TaskFileLoader.add_constructor](../symphony/tracker/files.py) 将 YAML 时间戳保持为字符串，注册在专有 loader 上。 |
| P1　模块级 `list/dict/set` 字面量或推导式的赋值 | 7 | 1 | 0 | 生产为 `_OPTIONS`、`SPECS`、`LABELS`、`TYPE_LABELS`、`_ENGINE`、`_STATES`、`__all__`。定义了可变对象并不表明已发生修改。构造调用、间接引用和容器类型别名不计。 |
| `global`／`nonlocal` 语句 | 0／2 | 0／3 | 0／0 | [校验进程](../symphony/check_runner.py) 的信号回调设置取消标志；[文件监听器](../symphony/tracker/files.py) 的扫描回调更新本轮共享的序号。 |
| 局部 `def/async def`／`:=` 节点 | 33／14 | 20／1 | 0／0 | 局部函数按最近的类或函数定义是函数计。既有捕获会话的异步回调，也有框架路由。局部定义数量不等于闭包数量。 |
| `Any` 名称引用／字典字面量（其中含其他字典） | 2／661（78） | 0／286（69） | 0／1（0） | `Any` 用于序列化、摘要的开放输入。[domain](../symphony/domain.py) 已有 Task、Observation 等模型；事件 JSON、外部载荷和测试数据仍大量使用 dict。嵌套次数衡量语法形状，无法识别未类型化的跨层契约。 |
| P2　类定义／多基类／名字含 Mixin | 104／1／0 | 28／0／0 | 1／0／0 | 唯一多基类为 [RunStatus(str, Enum)](../symphony/models.py)。基类数无法区分枚举值类型和业务实现继承。 |
| 以 ABC 或 Protocol 为直接基类 | 3／2 | 0／0 | 0／0 | 平台、执行适配器、旧 tracker 的抽象类，以及运行时执行和会话协议。插件实例按部署选择，有具体调用入口。 |
| 名称含 Manager、Factory 或 Service 的类 | 3 | 1 | 0 | 生产是 WorkspaceManager、ServiceConfig、Service，没有含 Factory 的类。名称不说明有无状态。 |
| 扣除 docstring 后仅一条 `return [await] obj.method(...)` 的函数 | 11 | 1 | 0 | 包括摘要计算、查询封装和闭包适配；也包含对参数做复杂计算后再调方法的函数。只能据此挑选人工审查样本。 |
| PEP 695 类／函数类型参数，或注解内下标表达式连续嵌套至少三层¹ | 均 0 | 均 0 | 均 0 | type alias 右侧以及字符串注解内的类型表达式未计。实际使用的 Callable 能说明回调参数和返回值。 |
| P3　lambda（其中体内含布尔运算、条件表达式、推导式或另一 lambda） | 38（3） | 16（0） | 0（0） | 绝大部分用于简短回调、排序键或默认值；复合 3 处是人工阅读样本，不据此推断“不合法”。 |
| 推导式含生成器表达式（多生成子句或包含另一推导式） | 309（14） | 10（0） | 0（0） | 单层映射、过滤和 `any(...)` 很常见；同时有两级迭代和嵌套聚合。 |
| 条件表达式（含另一条件表达式） | 246（5） | 13（0） | 0（0） | 嵌套集中在 [observability](../symphony/observability.py) 的展示逻辑；同一表达式跨多层时外层和中层可能都计入。 |
| 函数内位于第四层及更深的控制语句节点² | 205 | 8 | 0 | 包括错误收尾、协议解析、事务处理。`elif` 在 AST 中是另一个 `If`，深度并不等价于源码缩进或维护成本。 |

¹ 在形参、返回值和显式变量注解内，统计一条 AST 路径上至少三个 `Subscript` 节点的注解。² 控制节点取 `if/for/async for/while/try/try*/with/async with/match`；向上数到最近类或函数边界，包括当前节点。

### 抽象与真实调用方

- [Service](../symphony/settings.py) 持有仓库集合、配置与绑定，[cli.run](../symphony/cli.py) 在初始装配和重载时使用它；ServiceConfig 是配置数据。[WorkerExecution](../symphony/execution.py) 组合 WorkspaceManager 来管理工作区及钩子，测试独立实例化它。单靠 `Service` 或 `Manager` 名称会误报这些现有对象。
- 根据生产代码中类的直接基类名称建图，只数同仓定义之间的边。104 个类按最大深度 0、1、2、3 分别有 **63、31、7、3** 个。深度为 3 的链是 [LinearPlatform、JiraPlatform、AsanaPlatform → HostedPlatform → PollingPlatform → TaskPlatform](../symphony/tracker/services.py)。HostedPlatform 持有网络客户端，PollingPlatform 负责轮询；新逻辑应先确认是否需要同一生命周期与协议。继承深度阈值可能迫使三种实现复制已有行为。
- [WorkerExecution._transport](../symphony/execution.py) 汇集 task、工作区、上次运行信息及部署选项再构造会话；单条 return 也可能承担参数绑定。对转发层检查真实入参、资源归属和调用点后，再判断合并或保留。是否纯、是否通过别名修改状态、工厂是否必要等都不宜用 AST 计数下结论。

### 如何复核

在上述基线的仓库根执行。下例重算四个直接语法指标与各组文件数；其余行使用同一组文件和上表明确的节点筛选口径。核对调用时同时检查导入、接收者和调用链。

```sh
python3.12 - <<'PY'
import ast
from pathlib import Path

for files in (Path("symphony").rglob("*.py"), Path("tests").rglob("*.py"), [Path("hatch_build.py")]):
    files = sorted(files)
    nodes = [node for file in files for node in ast.walk(ast.parse(file.read_text(encoding="utf-8")))]
    print(len(files), {kind.__name__: sum(isinstance(node, kind) for node in nodes)
                       for kind in (ast.NamedExpr, ast.Nonlocal, ast.Lambda, ast.Dict)})
PY
```
