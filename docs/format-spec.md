# linkgar 格式规范 (v0.1)

linkgar 是面向智能驾驶轻图（HD Map）的 **link-centric（边主存储）** 图数据格式。
它在 [GraphAr](https://github.com/apache/incubator-graphar) v1 的文件布局与元信息之上增加一个
向后兼容的 `x_linkgar` 扩展块，用于：

1. **把道路要素属性直接存储在边上**：智驾轻图中 `action`、前后景车道
   (`fg_lane_ids` / `bg_lane_ids`)、link 几何等绝大多数属性天然绑定在 link 上。按边存储
   避免了"顶点存关系索引 + 侧表 join"带来的额外内存与随机访问。
2. **属性组（Property Group）物理分离**：不同访问模式/生命周期的属性写入不同的 chunk 文件，
   读取时按需只触碰包含目标列的属性组文件。
3. **显式稳定边主键 (`edge_id` / `link_id`)**：通过三种索引模式之一将 `edge_id` 以
   O(1) 或 O(log E) 定位到 CSR 行，实现 `ReadLink(link_id)` 单条查询。
4. **Parquet 持久化 + Arrow IPC 镜像双写**：Parquet 作为规范存储，Arrow IPC（64 字节对齐）
   作为可选的 mmap 零拷贝读取镜像。

> 未识别的 `x_linkgar` 字段会被标准 GraphAr 读取器忽略（YAML 顶部级别扩展键），
> 物理文件与列命名保持 GraphAr v1 约定。

---

## 1. 目录布局

设 `graph.yml` 中 `prefix: ./`，则所有相对路径位于数据集根目录（下称 *数据根*，data prefix）。
典型布局（以 `lane` 顶点和 `lane_link_lane` 边为例）：

```
hdmap.graph.yml                          # 图级元信息
lane.vertex.yml                          # 顶点元信息 (GraphAr 约定 <type>.vertex.yml)
lane_lane_link_lane_lane.edge.yml        # 边元信息 (<src>_<edge>_<dst>.edge.yml)

vertex/lane/
  vertex_count                           # 8 字节原始 int64 (小端)
  identity/chunk0                        # 顶点属性组 chunk (Parquet，无扩展名)
  identity/chunk1
  geometry/chunk0
  geometry/chunk1

edge/lane_link_lane/
  ordered_by_source/
    vertex_count                         # 8 字节原始 int64：源顶点数
    edge_count0                          # 8 字节原始 int64：第 0 个顶点 chunk 的边数
    edge_count1
    offset/chunk0                        # _graphArOffset (int64, local_vertices + 1)
    offset/chunk1
    adj_list/part0/chunk0                # _graphArSrcIndex + _graphArDstIndex
    adj_list/part0/chunk1
    adj_list/part1/chunk0
    identity/part0/chunk0                # 边属性组 chunk（仅属性列，与 adj_list 行对齐）
    lane_context/part0/chunk0
    geometry/part0/chunk0
  index/
    lane_link_lane_index.arrow           # edge_id -> CSR ordinal 侧车 (dense / sorted)

arrow/                                   # Arrow IPC mmap 镜像 (x_linkgar.arrow_cache_root)
  vertex/lane/identity/chunk0.arrow
  edge/lane_link_lane/ordered_by_source/adj_list/part0/chunk0.arrow
  edge/lane_link_lane/ordered_by_source/identity/part0/chunk0.arrow
  ...
```

命名规则（与 Apache GraphAr v1 一致）：

| 对象 | 路径（相对数据根） | 列 |
| --- | --- | --- |
| 顶点属性组 chunk | `{vertex.prefix}{pg.prefix}chunk{n}` | `_graphArVertexIndex` (int64) + 属性列 |
| 顶点计数 | `{vertex.prefix}vertex_count` | 原始 int64（8 字节小端二进制） |
| 邻接表 chunk | `{edge.prefix}{adj.prefix}adj_list/part{vc}/chunk{ec}` | `_graphArSrcIndex`, `_graphArDstIndex` (int64) |
| 偏移表 | `{edge.prefix}{adj.prefix}offset/chunk{vc}` | `_graphArOffset` (int64)，长度 `local_vertices + 1` |
| 边属性组 chunk | `{edge.prefix}{adj.prefix}{pg.prefix}part{vc}/chunk{ec}` | 仅属性列（与邻接表 chunk 行一一对齐） |
| 有向边计数 | `{edge.prefix}{adj.prefix}edge_count{vc}` | 原始 int64（8 字节小端二进制） |
| 边源顶点数 | `{edge.prefix}{adj.prefix}vertex_count` | 原始 int64（8 字节小端二进制） |
| 边主键索引 | `{edge.prefix}index/{edge_type}_index.arrow` | 见第 4 节 |

- `{edge.prefix}{adj.prefix}` 默认为 `{edge.prefix}ordered_by_source/`（当 `adj_lists[].prefix` 为空）。
- `vc` 为源顶点 chunk 序号，`ec` 为该顶点 chunk 内的边 chunk 序号。
- 文件无扩展名（GraphAr 约定），`file_type` 在元信息中声明为 `parquet`。

---

## 2. 元信息

### 2.1 `<name>.graph.yml`

标准 GraphAr 字段 + `x_linkgar`：

```yaml
name: hdmap_demo
prefix: ./
vertices:
  - lane.vertex.yml
edges:
  - lane_lane_link_lane_lane.edge.yml
version: gar/v1
x_linkgar:
  version: linkgar/v1
  arrow_cache_root: arrow/     # Arrow IPC 镜像根目录（相对数据根）；为空或缺失表示无镜像
```

加载时兼容 `vertices` / `edges` 列表中的文件名；`edges` 可省略（空图不允许）。

### 2.2 `<type>.vertex.yml`

```yaml
type: lane
chunk_size: 4096
prefix: vertex/lane/
property_groups:
  - prefix: identity/
    file_type: parquet
    properties:
      - name: lane_id
        data_type: int64
        is_primary: false
        is_nullable: true
  - prefix: geometry/
    file_type: parquet
    properties:
      - name: points_xy
        data_type: list<float>
        is_primary: false
        is_nullable: true
      - name: length
        data_type: double
        is_primary: false
        is_nullable: true
version: gar/v1
```

- 顶点内部 id 即其写入行号 `0..N-1`（跨 chunk 连续）；`_graphArVertexIndex` 列显式存储该全局 id。
- `chunk_size` 为每个顶点 chunk 的最大行数；第 `c` 个 chunk 行数为
  `min(chunk_size, N - c * chunk_size)`。

### 2.3 `<src>_<edge>_<dst>.edge.yml`

```yaml
src_type: lane
edge_type: lane_link_lane
dst_type: lane
chunk_size: 16384            # 每个边 chunk 的最大边数
src_chunk_size: 4096         # 每个源顶点 chunk 的顶点数
dst_chunk_size: 4096
directed: true
prefix: edge/lane_link_lane/
adj_lists:
  - ordered: true
    aligned_by: src
    file_type: parquet
property_groups:
  - prefix: identity/
    file_type: parquet
    properties:
      - name: link_id
        data_type: int64
        is_primary: false
        is_nullable: true
      - name: action
        data_type: int32
        is_primary: false
        is_nullable: true
      - name: action_label
        data_type: string
        is_primary: false
        is_nullable: true
  - prefix: lane_context/
    file_type: parquet
    properties:
      - name: fg_lane_ids
        data_type: list<int64>
        is_primary: false
        is_nullable: true
      - name: bg_lane_ids
        data_type: list<int64>
        is_primary: false
        is_nullable: true
      - name: is_virtual
        data_type: bool
        is_primary: false
        is_nullable: true
  - prefix: geometry/
    file_type: parquet
    properties:
      - name: points_xy
        data_type: list<float>
        is_primary: false
        is_nullable: true
      - name: length
        data_type: double
        is_primary: false
        is_nullable: true
version: gar/v1
x_linkgar:
  version: linkgar/v1
  edge_primary: true
  primary_key: link_id
  index:
    mode: dense                # identity | dense | sorted
    base_id: 100000            # 仅 identity / dense 写出
    count: 80000
    file_type: arrow
    path: edge/lane_link_lane/index/lane_link_lane_index.arrow   # 仅 dense / sorted 写出
```

`x_linkgar` 扩展字段：

| 字段 | 含义 |
| --- | --- |
| `version` | `linkgar/v1` |
| `edge_primary` | `true` 表示该边类型拥有显式主键，可按 `edge_id` 随机访问 |
| `primary_key` | 主键属性名（必须在 `property_groups` 中声明且类型为 `int64`） |
| `index.mode` | `identity` / `dense` / `sorted`，写入时自动选择 |
| `index.base_id` | `identity`/`dense` 下 `edge_id` 的最小值 |
| `index.count` | 边总数 |
| `index.file_type` | 固定为 `arrow`（侧车始终为 Arrow IPC 文件） |
| `index.path` | 侧车文件路径（相对数据根），`identity` 模式无文件、为空 |

> 写入器允许在 `GraphWriter::Create` 时 `index.mode` 为空（尚未构建索引），
> 由 `WriteEdgeType` 完成构建并回填；`Close()` 落盘后的元信息必然包含完整 `index`。

---

## 3. 物理文件细节

### 3.1 顶点 chunk

每个顶点属性组独立成文件：

- `_graphArVertexIndex`：`int64`，该 chunk 内各行的全局顶点 id。
- 其余列为该属性组声明的属性，按元信息顺序排列。
- 只包含该属性组的列，不包含其他属性组的列。

### 3.2 边 chunk 与 CSR 布局

写入端接收逻辑边表（列：`src`、`dst` 及全部声明的属性），执行**按 `src` 的稳定排序**：

1. `src` 相同边的相对顺序保持为输入行顺序（稳定排序）。
2. 排序后的全局位置称为 **CSR ordinal**（`0..E-1`），按 `vc` 递增连续编号。
3. 第 `vc` 个源顶点 chunk 覆盖源顶点 `[vc * src_chunk_size, min(V, (vc+1) * src_chunk_size))`，
   其边数写入 `edge_count{vc}`（原始 int64），`local_vertices` 为该 chunk 的源顶点数。
4. `offset/chunk{vc}` 内的 `_graphArOffset` 是长度为 `local_vertices + 1` 的前缀和数组：
   `_graphArOffset[i]` 是顶点 `vc * src_chunk_size + i` 在该顶点 chunk 边序列中的起始位置，
   末尾元素等于 `edge_count{vc}`。
5. 该顶点 chunk 的边序列按 `chunk_size` 切分为 `ec = 0..ceil(edge_count{vc} / chunk_size) - 1`：
   - `adj_list/part{vc}/chunk{ec}`：`_graphArSrcIndex`、`_graphArDstIndex` 两列 int64。
   - 每个属性组 `pg` 写 `{pg.prefix}part{vc}/chunk{ec}`：仅含该组属性列，行数/行序与邻接表
     chunk 完全一致，因此可按行号直接拼接读取。

### 3.3 Parquet 规范文件

写入器生成的 Parquet 文件使用：可配置压缩（默认 `lz4`，可选 `zstd`/`snappy`/`none`）、
字典编码开启、统计信息开启、`ARROW:schema` 元数据写入、每个 chunk 文件单个 row group。
规范文件是完整、自包含的读取路径；不依赖 Arrow 镜像即可读取。

### 3.4 Arrow IPC 镜像（可选加速层）

当 `options.write_arrow_cache = true`（默认）且 `x_linkgar.arrow_cache_root` 非空（默认
`arrow/`）时，每个规范 chunk 文件在数据根下镜像为：

```
{arrow_cache_root}{canonical_rel_path}.arrow
```

- 内容为与对应 Parquet 文件相同 schema 的单 RecordBatch Arrow IPC file。
- 写入使用 `IpcWriteOptions::alignment = 64`，保证缓冲区自然对齐、适合 mmap 零拷贝。
- 读取端优先 `MemoryMappedFile` + `RecordBatchFileReader`，对列/行切片不复制数据，
  Arrow 内存池占用近似为 0；若某 chunk 不存在镜像，则逐文件回退到 Parquet。
- 读取端可配置容量受限的 LRU 缓存（`OpenOptions::arrow_table_cache_size`，默认 64）
  复用已 mmap 的 chunk 表，避免重复 mmap 与 footer 解析；0 表示禁用缓存。
- 写入 `write_arrow_cache = false` 时不会产生 `arrow/` 目录与镜像；边索引侧车不受影响。

---

## 4. edge_id 主键索引

### 4.1 CSR ordinal 与 chunk 定位

`LocateByEdgeId(edge_type, edge_id)` 返回：

```
LinkLocation { vertex_chunk, edge_chunk, row_in_chunk, csr_ordinal }
```

映射公式：

```
vchunk_prefix[0] = 0
vchunk_prefix[i+1] = vchunk_prefix[i] + edge_count{i}
vc   = upper_bound(vchunk_prefix, ordinal) - 1
local = ordinal - vchunk_prefix[vc]
ec    = local / chunk_size
row   = local % chunk_size
```

`vchunk_prefix` 在读取端首次需要索引时由各 `edge_count{vc}` 原始 int64 文件构建并缓存；
`vchunk_prefix.back()` 必须等于 `index.count`，否则视为元信息不一致错误。

### 4.2 三种索引模式

写入 `WriteEdgeType` 时根据主键分布自动选择：

| 模式 | 判定条件 | 额外存储 | 查询复杂度 | 侧车内容 |
| --- | --- | --- | --- | --- |
| `identity` | `max_id - min_id == E - 1` 且每个 `edge_id = base_id + i` 对应的 CSR ordinal 恰为 `i` | 0 字节 | O(1) | 无文件 |
| `dense` | `max_id - min_id == E - 1` 但不满足 identity | 4 字节/边 | O(1) | 单列 `row: int32`，长度 E；`row[id - base_id] = ordinal` |
| `sorted` | 主键非连续 | 16 字节/边 | O(log E) | `id: int64` 升序 + `ordinal: int64` |

边界行为：

- 主键为空值、重复、或边数超过 `2^31 - 1`（`INT32_MAX`）时写入失败。
- E == 0：直接记为 `identity`，`base_id = 0`，`count = 0`，无侧车。
- 读取时 `identity`/`dense` 检查 `base_id <= id < base_id + count`；`sorted` 二分查找。
  未命中返回 `KeyError`（"not found"）。
- `dense` / `sorted` 侧车始终为 Arrow IPC 文件（不受 `write_arrow_cache` 影响，
  也不计入 Parquet 文件），路径为 `{edge.prefix}index/{edge_type}_index.arrow`，
  相对于数据根。

---

## 5. 数据类型

| 元信息 `data_type` | Arrow 类型 |
| --- | --- |
| `bool` | boolean |
| `int32` | int32 |
| `int64` | int64 |
| `float` | float32 |
| `double` | float64 |
| `string` | utf8 (`large_utf8` 读取时也归一化为 `string`) |
| `date` | date32 |
| `timestamp` | timestamp[ms] |
| `list<T>` | list<T>，`T` 可为 bool/int32/int64/float/double/string（不支持嵌套 list/date/timestamp） |

保留名称与约束：

- 边属性名禁止使用 `src`、`dst`（逻辑边表的端点保留列）。
- 物理列 `_graphArVertexIndex`、`_graphArSrcIndex`、`_graphArDstIndex`、`_graphArOffset`
  为内部保留列。
- 同一顶点/边类型内，属性名跨属性组唯一；属性组 `prefix` 唯一。
- 顶点和边至少各有一个属性组；边必须声明至少一个 `ordered_by_source` 邻接表。

---

## 6. 写入与读取语义

### 6.1 Writer (`GraphWriter`)

- `GraphWriter::Create(dataset_dir, GraphInfo, WriteOptions)`：校验元信息，创建目录，
  补齐 `x_linkgar` 默认值（`version=linkgar/v1`、`arrow_cache_root=arrow/`），
  校验压缩参数。此时不写元信息文件。
- `WriteVertexType(vertex_type, table)`：逻辑顶点表列 = 声明的全部顶点属性（列顺序任意）；
  校验列齐全、无多余列、类型与声明一致；按 chunk 写各属性组 chunk、`vertex_count` 与镜像。
- `WriteEdgeType(edge_type, table[, src_vertex_count])`：
  - 输入列 = `src` (int64)、`dst` (int64) + 全部声明的边属性；校验列/类型/端点范围
    （端点不得为负；若源/目标顶点类型已写入，则会额外检查上界）。
  - 稳定排序后写 CSR 文件；若 `x_linkgar.edge_primary = true` 且
    `options.build_edge_index = true`（默认），构建并写出索引侧车，回填元信息中的 `index`。
  - 单独调用时若不传 `src_vertex_count`，要求源顶点类型此前已写入。
- `Close()`：校验最终元信息并写出 `*.graph.yml`、顶点/边 YAML 及索引信息。元信息只在
  `Close()` 落盘，因此半成品数据集不会被误认为有效数据集。关闭后再次写入会报错。
- `WriteOptions`：
  - `write_arrow_cache`（默认 true）：是否写 Arrow IPC 镜像。
  - `build_edge_index`（默认 true）：是否为 `edge_primary` 边类型构建索引。
  - `parquet_compression`（默认 `"lz4"`）：`lz4` / `zstd` / `snappy` / `none`。

### 6.2 Reader (`GraphReader`)

- `GraphReader::Open(dir_or_graph_yml, OpenOptions)`：接受数据集目录（内含唯一
  `*.graph.yml`）或 `.graph.yml` 路径；加载并校验全部元信息。
- `OpenOptions`：
  - `prefer_arrow_cache`（默认 true）：优先读取 Arrow IPC 镜像，缺失时回退 Parquet；
    设为 false 强制走规范 Parquet 路径。
  - `arrow_table_cache_size`（默认 64）：mmap chunk 表 LRU 缓存条目数，0 为关闭。
- 计数：`VertexCount`、`EdgeCountsPerVertexChunk`、`TotalEdges`。
- 原始 chunk 读取：
  - `ReadVertexPropertyGroup(vertex, group, chunk[, columns])`
  - `ReadAdjListChunk(edge, vc, ec[, columns])`
  - `ReadEdgePropertyGroup(edge, group, vc, ec[, columns])`
  - `ReadOffsets(edge, vc)`
  - `columns` 为空表示全部列；可按文件内列名投影。
- `LocateByEdgeId(edge, edge_id)`：按第 4 节映射返回 `LinkLocation`。
- `ReadLink(edge, edge_id, groups, columns, include_endpoints)`：
  - `groups` 为空表示所有属性组；非空时只允许列出的组（未知组报错）。
  - `columns` 为空表示所选组的全部属性；非空时每个列必须在所选组内存在。
  - **只打开并读取包含所选列的属性组 chunk 文件**（按命名空间/组分离的核心收益）。
  - `include_endpoints = true` 时结果前两列为 `src`、`dst`，随后按元信息中属性组顺序与
    组内属性顺序输出所选列；`false` 时仅属性列。
  - 单条边查询仅触碰定位所需的一个 adj_list chunk、相关属性组 chunk（以及首次索引加载）。
- `GetOutEdges(edge, src_vertex, groups, columns, include_endpoints)`：
  - 读取该顶点所在顶点 chunk 的 `_graphArOffset`，切片 `[begin, end)`；
  - 跨多个边 chunk 时逐 chunk 读取并水平拼接所选列，垂直拼接成单表；
  - 无出边时返回 0 行但 schema 完整的表（含端点时列含 `src`,`dst`）。
- 错误处理：未知顶点/边类型、未知属性组/列、越界参数、缺失边主键均返回非 OK 的
  `arrow::Status`（未知 key 类使用 `KeyError`，格式/参数类使用 `Invalid`）。

---

## 7. v0.1 支持范围与限制

- 仅支持 `ordered_by_source` 邻接表（`adj_lists` 必须包含 `ordered=true, aligned_by=src`）；
  `ordered_by_destination` 等暂不支持。
- 仅支持 `file_type: parquet` 的属性组与邻接表（Arrow IPC 为自动生成的镜像，不是独立
  `file_type`）。
- 边主键仅支持单个 `int64` 属性；单边类型边数上限 `2^31 - 1`。
- `GraphReader` 非线程安全（单个实例不应跨线程并发调用）；不同线程可使用各自实例，
  底层文件只读、mmap 镜像可共享。
- 不支持更新/追加；数据集一次完整写出。分块写入（按顶点/边 chunk 流式构建）留作后续扩展。

## 8. 后续可扩展方向

- 按 `ordered_by_destination` / 双向邻接表与 `aligned_by: dst`。
- 顶点/边流式分块写入与增量索引构建。
- 顶点主键索引（类似 `edge_primary` 的 `vertex_primary`）。
- 压缩镜像（Arrow IPC compression）与按属性组选择是否生成镜像。
- Zarr/ORC 等其他 GraphAr file_type 的镜像策略。
