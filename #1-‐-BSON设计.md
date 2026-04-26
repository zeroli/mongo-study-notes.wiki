下面结合 MongoDB 源码（bson）系统讲解 BSON 的设计与典型接口用法。

## 一、BSON 是什么

BSON（**B**inary J**SON**）是一种二进制编码的、JSON 风格的文档格式，相对 JSON 增加了类型系统（Date、ObjectId、Decimal128、BinData 等）、明确长度前缀（O(1) 跳跃、零拷贝读取）和小端字节序固定布局。MongoDB 用它做 wire protocol、磁盘存储、内存表示统一格式。

源码位置：bson，核心三件套：
- bsontypes.h — 类型枚举
- bsonobj.h — 只读视图
- bsonelement.h — 单字段视图
- bsonobjbuilder.h — 构造器

## 二、二进制布局

源码注释（bsonobj.h）规定的格式：

```
document  ::= int32(totalSize)  element*  '\x00'(EOO)
element   ::= byte(type) cstring(fieldName) value
```

| 类型 (BSONType) | 编码值 | value 编码 |
|---|---|---|
| `NumberDouble` | 1 | 8 字节 IEEE754 |
| `String` | 2 | int32(len 含\0) + utf8 + '\0' |
| `Object` | 3 | 嵌套 document |
| `Array` | 4 | 嵌套 document，字段名是 "0","1",... |
| `BinData` | 5 | int32(len) + byte(subtype) + bytes |
| `jstOID` | 7 | 12 字节 ObjectId |
| `Bool` | 8 | 1 字节 |
| `Date` | 9 | int64 毫秒 |
| `jstNULL` | 10 | 空 |
| `RegEx` | 11 | cstring + cstring |
| `NumberInt` | 16 | int32 |
| `bsonTimestamp` | 17 | int64 |
| `NumberLong` | 18 | int64 |
| `NumberDecimal` | 19 | 16 字节 IEEE754-2008 |
| `MinKey/MaxKey` | -1/127 | 空 |

枚举见 bsontypes.h。

例如 `{ "a": 3, "b": "abc" }` 编码：

```
[1B 00 00 00]                  // totalSize = 27
  10 'a' 00  [03 00 00 00]     // type=NumberInt, name="a", val=3
  02 'b' 00  [04 00 00 00] 'a' 'b' 'c' 00   // String "abc"
00                             // EOO
```

## 三、核心类设计

### 1. `BSONObj` —— 只读文档视图（bsonobj.h）

设计要点：
- 内部只有两个成员：`const char* _objdata`（指向 BSON 字节流首部，前 4 字节就是 totalSize）和 `ConstSharedBuffer _ownedBuffer`。
- **零拷贝**：构造可只持指针（unowned，例如指向 mmap 文件、网络缓冲），也可通过 `getOwned()` 升级到引用计数共享缓冲（owned）。
- 引用计数非线程安全；`BSONObj` 本身是不可变的。
- 通过 `objsize()` O(1) 拿大小，`firstElement()`、`getField()`、`BSONObjIterator` 进行字段访问。

### 2. `BSONElement` —— 单字段视图（bsonelement.h）

```
<type><cstring fieldName><value>
 |---------- size() -----------|
```

`BSONElement` 内部仅一个 `const char* data`，所有 `type()`、`fieldName()`、`valuesize()`、`Int()`、`String()` 都是基于偏移 + 小端读取，零分配。`Obj()`、`String()` 这种大写首字母方法在类型不匹配时会抛 `AssertionException`（bsonelement.h）。

### 3. `BSONObjBuilder` —— 写入构造器（bsonobjbuilder.h）

用 CRTP 模式 `BSONObjBuilderBase<Derived, B>` 实现。构造时先 `_b.skip(sizeof(int))` 占位 totalSize，并 `_b.reserveBytes(1)` 预留 EOO 字节，保证 `done()` 不会因扩容失败。`append(...)` 系列重载按上面的 wire 格式直接写 `BufBuilder`，`done()`/`obj()` 时回填 totalSize 并写入 EOO。

兄弟类：`BSONArrayBuilder`、`UniqueBSONObjBuilder`（不同所有权策略）、`BSONObjBuilder`（默认 `BufBuilder`）。

## 四、使用接口案例

### 案例 1：构造文档

```cpp
#include "mongo/bson/bsonobjbuilder.h"
using namespace mongo;

BSONObj doc = BSONObjBuilder()
    .append("name", "Alice")
    .append("age", 30)
    .append("score", 92.5)
    .append("active", true)
    .appendDate("createdAt", Date_t::now())
    .append("oid", OID::gen())
    .obj();   // 完成并返回 owned BSONObj
```

便捷宏（bsonmisc.h）：

```cpp
BSONObj q = BSON("age" << GTE << 18 << "name" << "Alice");
// 等价: { age: { $gte: 18 }, name: "Alice" }
```

### 案例 2：嵌套对象与数组

```cpp
BSONObjBuilder b;
b.append("user", "bob");
{
    BSONObjBuilder sub(b.subobjStart("addr"));
    sub.append("city", "Beijing");
    sub.append("zip", 100000);
    sub.done();
}
{
    BSONArrayBuilder arr(b.subarrayStart("tags"));
    arr.append("vip");
    arr.append("new");
    arr.done();
}
BSONObj out = b.obj();
// { user: "bob", addr: { city:"Beijing", zip:100000 }, tags:["vip","new"] }
```

或用宏：

```cpp
BSONObj o = BSON("addr" << BSON("city" << "Beijing" << "zip" << 100000)
                 << "tags" << BSON_ARRAY("vip" << "new"));
```

### 案例 3：读取与遍历

```cpp
// 直接按字段名取
int age = doc["age"].Int();              // 类型不符直接抛
std::string name = doc.getStringField("name").toString();

// 安全检查
BSONElement e = doc["score"];
if (e.ok() && e.isNumber()) {
    double s = e.numberDouble();
}

// 遍历
for (BSONElement el : doc) {              // 用 BSONObjStlIterator
    std::cout << el.fieldName() << " : " << el.toString() << "\n";
}
```

### 案例 4：从原始缓冲区构造（零拷贝）

```cpp
const char* buf = recvFromNetwork();      // 来自 wire/磁盘
BSONObj view(buf);                        // unowned: 不拷贝
// 必要时升级到 owned，脱离原 buffer 生命周期
BSONObj kept = view.getOwned();
```

### 案例 5：校验不可信数据

```cpp
#include "mongo/bson/bson_validate.h"
Status st = validateBSON(buf, len);
if (!st.isOK()) { /* 拒绝 */ }
BSONObj safe(buf);
```

### 案例 6：比较

```cpp
#include "mongo/bson/simple_bsonobj_comparator.h"
auto& cmp = SimpleBSONObjComparator::kInstance;
bool eq = cmp.evaluate(a == b);
auto set = cmp.makeBSONObjSet();          // BSONObj 用比较器构造的容器
```

## 五、设计要点小结

1. **格式自描述 + 长度前缀** —— 父级 totalSize 让解析器跳过整个子文档；嵌套结构 O(深度) 而非 O(全部字节)。
2. **BSONObj/BSONElement 都是“视图”** —— 不拷贝，仅持 `const char*`，`size()` 由布局直接算出；适合 mmap/wire 直读。
3. **所有权显式分离** —— owned（`ConstSharedBuffer` 引用计数共享） vs unowned（裸指针借用），用 `getOwned()` 显式升级。
4. **Builder 单遍生成** —— 预留 totalSize 与 EOO，写完回填，避免二次分配；`subobjStart`/`subarrayStart` 共享父 builder 的 `BufBuilder` 写嵌套，避免子对象拷贝。
5. **类型枚举紧贴 spec** —— 数值连续便于跳表，`isNumericBSONType`、`isVariableWidthType` 等纯函数（bsontypes.h）支持快速分派。
6. **比较语义可插拔** —— `BSONComparatorInterfaceBase` + `Simple/Unordered` 比较器，统一处理 collation、字段顺序敏感性。
7. **深度限制** —— bson_depth.h 防止递归对象解析爆栈；`validateBSON` 在外部边界校验。

如果你需要进一步深入某一块（例如 `BSONObjIterator` 的实现、`BufBuilder` 内存增长策略、或 `mutable/` 下的可修改 BSON 文档树），告诉我具体方向即可。