# linkgar — 面向智驾轻图的边主存储图格式（C++）

`linkgar` 是一个 GraphAr v1 兼容超集的 C++ 存储格式与库，用于存储智能驾驶地图（轻图 / HD Map）数据。
它将智驾轻图中天然绑定在道路 link 上的要素（`action`、前后景车道 `fg_lane_ids`/`bg_lane_ids`、
link 几何等）**直接作为边属性存储**，通过显式 `edge_id` 主键索引 + 按属性组物理分离的
Parquet chunk + Arrow IPC mmap 镜像，在内存占用和随机访问速度上同时优化。

- 格式规范：[docs/format-spec.md](docs/format-spec.md)
- 命名空间：`linkgar`；C++20；依赖 Apache Arrow / Parquet / ArrowCompute（已在 Arrow 25.0.0 验证）

## 核心特性

1. **边主存储（GraphAr 兼容超集）**
   - 复用 `.graph.yml` / `.vertex.yml` / `.edge.yml`、GraphAr 路径与内部列约定
     （`_graphArVertexIndex`、`_graphArSrcIndex`、`_graphArDstIndex`、`_graphArOffset`、
     无扩展名 chunk 文件、8 字节原始 int64 计数文件）。
   - 新增 `x_linkgar` 扩展块，标准 GraphAr 读取器可忽略。
2. **属性组分离与列裁剪**
   - 边的 `identity` / `lane_context` / `geometry` 等属性组分别落盘为独立的 chunk 文件。
   - `ReadLink` / `GetOutEdges` 按请求的属性组与列**只触碰相关文件**。
3. **edge_id 主键索引（三种自适应模式）**
   - `identity`：`edge_id` 与 CSR 顺序一致时零额外存储，O(1)。
   - `dense`：主键连续但顺序不同时，4 字节/边 int32 查找表，O(1)。
   - `sorted`：主键稀疏时，`(id, ordinal)` int64 对，O(log E)。
   - 写入时自动判定，元信息记录 `mode/base_id/count/path`。
4. **Parquet 持久化 + Arrow IPC 镜像双写**
   - Parquet（LZ4 默认压缩、字典编码、统计信息）为规范存储与回退路径。
   - 每个 chunk 额外写出 64 字节对齐的 Arrow IPC 文件（`arrow/` 下镜像路径 + `.arrow`），
     读取端 `MemoryMappedFile` 零拷贝切片，并带 LRU chunk 表缓存（默认 64 项，可关闭）。
5. **无外部 YAML 依赖**：内置轻量 YAML 解析/序列化器。

## 构建

环境要求：CMake ≥ 3.20、C++20 编译器、Apache Arrow/Parquet/ArrowCompute（含 CMake 包）。
macOS 上可通过 Homebrew 安装：`brew install apache-arrow`。

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_PREFIX_PATH=/opt/homebrew
cmake --build build -j
```

## 运行测试与 Demo

```bash
# 测试（包含 6 组用例：YAML/元信息往返、读写全链路、三种索引模式、错误与恢复、选项与空边）
./build/test_linkgar build/test_data

# Demo：合成 40,000 车道顶点 / 80,000 link 边的智驾轻图并测试随机访问性能
./build/hdmap_demo build/demo_data
```

Demo 在本机（Apple Silicon, Release）的参考输出：

```
vertex [lane]: 40000 顶点, 10 chunks, parquet 20 文件 / 2.04 MB, arrow 20 文件 / 4.14 MB
edge [lane_link_lane]: 80000 边, 10 edge chunks, parquet 50 文件 / 5.64 MB,
                       arrow 51 文件 / 13.71 MB, index_mode=dense
写顶点耗时: ~46 ms, 写边+索引耗时: ~134 ms

LocateByEdgeId: 200000 次定位 avg ~79 ns/次 (dense)

随机点查 ReadLink(identity 组, columns=action/action_label):
  Arrow IPC mmap (5000 次): avg 3.3 us, p50 3.0 us, p99 5.9 us
  Parquet 解码   ( 100 次): avg 472 us, p50 452 us, p99 687 us

单次读取占用 (Arrow memory pool, 一条 link 的 identity 投影):
  Arrow IPC mmap: 0.0 KB   (零拷贝切片)
  Parquet 解码:   218.1 KB (需解码整个 chunk)

CSR 邻接遍历 GetOutEdges (1000 个源车道, 2000 条边):
  avg 5.2 us, p50 4.5 us, p99 40.5 us
```

## 快速上手

### 定义元信息

```cpp
#include "linkgar/writer.h"
#include "linkgar/reader.h"
#include "linkgar/arrow_util.h"

using namespace linkgar;

Property Prop(std::string name, std::string type) {
  Property p; p.name = std::move(name); p.data_type = std::move(type); return p;
}
PropertyGroup Group(std::string prefix, std::vector<Property> props) {
  PropertyGroup g; g.prefix = std::move(prefix); g.file_type = "parquet";
  g.properties = std::move(props); return g;
}

GraphInfo info;
info.name = "hdmap";
info.prefix = "./";
info.x_linkgar.version = "linkgar/v1";
info.x_linkgar.arrow_cache_root = "arrow/";

VertexInfo lane;
lane.type = "lane";
lane.chunk_size = 4096;
lane.prefix = "vertex/lane/";
lane.property_groups.push_back(
    Group("identity/", {Prop("lane_id", "int64"), Prop("speed_limit", "float")}));
info.vertices.push_back(lane);

EdgeInfo link;
link.src_type = "lane";
link.edge_type = "lane_link_lane";
link.dst_type = "lane";
link.chunk_size = 16384;
link.src_chunk_size = 4096;
link.dst_chunk_size = 4096;
link.prefix = "edge/lane_link_lane/";
link.adj_lists.push_back(AdjacentList{/*ordered=*/true, /*aligned_by=*/"src",
                                      /*file_type=*/"parquet", /*prefix=*/""});
link.property_groups.push_back(Group(
    "identity/", {Prop("link_id", "int64"), Prop("action", "int32"),
                  Prop("action_label", "string")}));
link.property_groups.push_back(Group(
    "lane_context/", {Prop("fg_lane_ids", "list<int64>"),
                      Prop("bg_lane_ids", "list<int64>"), Prop("is_virtual", "bool")}));
link.x_linkgar.version = "linkgar/v1";
link.x_linkgar.edge_primary = true;
link.x_linkgar.primary_key = "link_id";
info.edges.push_back(link);
```

### 写入

```cpp
auto writer = GraphWriter::Create("data/hdmap", info).ValueOrDie();

// 顶点表：列 = 声明的顶点属性（任意顺序），行号即内部顶点 id
auto lane_table = MakeTable(
    {"lane_id", "speed_limit"},
    {Int64ArrayFromVector({1000, 1001, 1002}), FloatArrayFromVector({60.f, 60.f, 40.f})});
auto vstats = writer->WriteVertexType("lane", lane_table).ValueOrDie();

// 边表：列 = src, dst + 全部声明的边属性；行顺序任意（写入时按 src 稳定排序）
auto link_table = MakeTable(
    {"src", "dst", "link_id", "action", "action_label", "fg_lane_ids", "bg_lane_ids",
     "is_virtual"},
    {Int64ArrayFromVector({2, 0, 1}),
     Int64ArrayFromVector({0, 1, 2}),
     Int64ArrayFromVector({100000, 100001, 100002}),
     Int32ArrayFromVector({1, 0, 2}),
     StringArrayFromVector({"turn_left", "straight", "turn_right"}),
     Int64ListArrayFromVectors({{0}, {2}, {0, 1}}),
     Int64ListArrayFromVectors({{1}, {0}, {1}}),
     BoolArrayFromVector({1, 0, 0})});
auto estats = writer->WriteEdgeType("lane_link_lane", link_table).ValueOrDie();
// link_id 100000..100002 连续但 CSR 顺序被打乱 -> 自动选择 dense 索引
writer->Close().ok();  // 元信息只在此处落盘
```

### 读取

```cpp
auto reader = GraphReader::Open("data/hdmap").ValueOrDie();

// 1) 按 link_id 点查，只读取 identity 与 lane_context 两个属性组中的指定列
auto link = reader->ReadLink(
    "lane_link_lane", 100001,
    /*groups=*/{"identity", "lane_context"},
    /*columns=*/{"action", "action_label", "fg_lane_ids"}).ValueOrDie();

// 2) 按源顶点（车道）做 CSR 邻接遍历
auto out_links = reader->GetOutEdges(
    "lane_link_lane", /*src_vertex=*/0,
    /*groups=*/{"identity"}, /*columns=*/{"action_label"}).ValueOrDie();

// 3) 仅定位不读数据
auto loc = reader->LocateByEdgeId("lane_link_lane", 100001).ValueOrDie();
// loc.vertex_chunk / loc.edge_chunk / loc.row_in_chunk / loc.csr_ordinal

// 4) 原始属性组 chunk 读取（顶点 / 边）
auto lanes = reader->ReadVertexPropertyGroup("lane", "identity", /*chunk=*/0).ValueOrDie();
```

更多细节（文件布局、列名、索引规则、读取语义与限制）见
[docs/format-spec.md](docs/format-spec.md)。

## 目录结构

```
include/linkgar/
  yaml.h        轻量 YAML DOM / 解析 / 输出
  types.h       GraphAr 类型名 <-> Arrow DataType
  metadata.h    GraphInfo / VertexInfo / EdgeInfo / x_linkgar 模型与校验
  arrow_util.h  Arrow 数组/表构建辅助
  writer.h      GraphWriter / WriteOptions / WriteStats
  reader.h      GraphReader / OpenOptions / LinkLocation
src/            对应实现
tests/          test_linkgar.cc
tools/          hdmap_demo.cc
docs/           format-spec.md
```

## 设计要点

- **为什么把属性放到边上**：轻图中 link 是决策/规划的最小查询单元；把 `action`、前背景
  车道、几何等直接作为边属性，`ReadLink(link_id)` 一次定位即获得完整业务对象，无需再按
  顶点侧表 join。顶点只保留车道自身稀疏属性，减少重复与内存放大。
- **属性组隔离**：`identity`（高频小字段）、`lane_context`（拓扑关系）、`geometry`（大列表）
  分开存储；只读 `action` 时不会触碰几何数据。
- **Arrow IPC 镜像的取舍**：Parquet 保证长期存储与跨语言兼容；Arrow IPC 64 字节对齐镜像
  以 mmap 零拷贝服务在线查询，内存池占用接近 0。镜像可选（`write_arrow_cache=false`）
  或部分缺失（逐文件回退 Parquet）。
- **索引自适应**：`identity` 零成本、`dense` 4B/边、`sorted` 16B/边，由写入器自动选择并
  记录在元信息中；读取端无需了解选择逻辑，统一通过 `LocateByEdgeId` / `ReadLink` 访问。
