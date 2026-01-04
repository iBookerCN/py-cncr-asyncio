# 5 非阻塞数据库驱动程序

本章涵盖

+   使用 asyncpg 运行与 asyncio 兼容的数据库查询

+   创建数据库连接池以并发运行多个 SQL 查询

+   管理异步数据库事务

+   使用异步生成器来流式传输查询结果

第四章探讨了使用 aiohttp 库进行非阻塞网络请求，并讨论了使用多个不同的 asyncio API 方法来并发运行这些请求。结合 asyncio API 和 aiohttp 库，我们可以并发运行多个长时间运行的网络请求，从而提高我们应用程序的运行时间。我们在第四章中学到的概念不仅适用于网络请求，也适用于运行 SQL 查询，并且可以提高数据库密集型应用程序的性能。

与网络请求类似，我们需要使用一个与 asyncio 兼容的库，因为典型的 SQL 库会在检索到结果之前阻塞主线程，从而阻塞事件循环。在本章中，我们将学习如何使用 asyncpg 库进行异步数据库访问。我们首先创建一个简单的模式来跟踪电子商务店面中的产品，然后我们将使用它来异步地运行查询。然后，我们将探讨如何在数据库中管理事务和回滚，以及设置连接池。

## 5.1 介绍 asyncpg

正如我们之前提到的，我们现有的阻塞库不能与协程无缝工作。为了并发地对数据库运行查询，我们需要使用一个使用非阻塞套接字的与 asyncio 兼容的库。为此，我们将使用一个名为 *asyncpg* 的库，它将允许我们异步地连接到 Postgres 数据库并对它们运行查询。

在本章中，我们将专注于 Postgres 数据库，但我们在这里学到的知识也适用于 MySQL 和其他数据库。aiohttp 的创建者也创建了 *aiomysql* 库，该库可以连接并针对 MySQL 数据库运行查询。虽然有一些差异，但 API 非常相似，知识可以迁移。值得注意的是，asyncpg 库没有实现 PEP-249 中定义的 Python 数据库 API 规范（可在 [`www.python.org/dev/peps/pep-0249`](https://www.python.org/dev/peps/pep-0249) 查找）。这是库实现者做出的一个有意识的选择，因为并发实现与同步实现本质上是不同的。然而，aiomysql 的创建者采取了不同的路线，并实现了 PEP-249，因此这个库的 API 对于那些使用过 Python 同步数据库驱动程序的人来说会感觉熟悉。

当前 asynpg 的文档可在 [`magicstack.github.io/asyncpg/current/`](https://magicstack.github.io/asyncpg/current/) 查找。既然我们已经对将要使用的驱动程序有了一些了解，让我们连接到我们的第一个数据库。

## 5.2 连接到 Postgres 数据库

要开始使用 asyncpg，我们将使用创建电子商务店面产品数据库的真实场景。我们将在这个章节中使用这个示例数据库来演示我们可能需要解决的该领域数据库问题。

开始创建我们的产品数据库并运行查询的第一步是建立数据库连接。在本节和本章的其余部分，我们假设您在本地机器上以默认端口 5432 运行了一个 Postgres 数据库，并且我们假设默认用户 `postgres` 的密码是 `'password'`。

警告 我们将在这些代码示例中硬编码密码以实现透明度和学习目的；但请注意，您绝对不应该在代码中硬编码密码，因为这违反了安全原则。始终将密码存储在环境变量或某种其他配置机制中。

您可以从 [`www.postgresql.org/download/`](https://www.postgresql.org/download/) 下载并安装 Postgres 的一个副本；只需选择您正在工作的适当操作系统即可。您还可以考虑使用 Docker Postgres 镜像；更多信息可以在 [`hub.docker.com/_/postgres/`](https://hub.docker.com/_/postgres/) 找到。

一旦我们设置了数据库，我们将安装 asyncpg 库。我们将使用 `pip3` 来完成这个任务，并且我们将安装写作时的最新版本，`0.0.23`：

```
pip3 install -Iv asyncpg==0.23.0
```

安装完成后，我们现在可以导入库并建立与数据库的连接。asyncpg 通过 `asyncpg.connect` 函数提供这个功能。让我们使用这个功能来连接并打印数据库版本号。

列表 5.1 以默认用户连接到 Postgres 数据库

```
import asyncpg
import asyncio

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='postgres',
                                       password='password')
    version = connection.get_server_version()
    print(f'Connected! Postgres version is {version}')
    await connection.close()

asyncio.run(main())
```

在前面的列表中，我们以默认的 `postgres` 用户和默认的 `postgres` 数据库创建了一个连接到我们的 Postres 实例。假设我们的 Postgres 实例正在运行，我们应该在我们的控制台上看到类似 `"Connected!` `Postgres` `version` `is` `ServerVersion(major=12,` `minor=0,` `micro=3,` `releaselevel='final'` `serial=0)"` 的输出，这表明我们已经成功连接到我们的数据库。最后，我们使用 `await` `connection.close()` 关闭数据库连接。

现在我们已经连接上了，但我们的数据库中目前还没有存储任何内容。下一步是创建一个我们可以与之交互的产品模式。在创建此模式时，我们将学习如何使用 asyncpg 执行基本查询。

## 5.3 定义数据库模式

要开始对数据库运行查询，我们需要创建一个数据库模式。我们将选择一个简单的模式，我们将其称为 `products`，模拟在线店面可能拥有的真实产品。让我们定义几个不同的实体，然后我们可以将它们转换为数据库中的表。

品牌

一个 *品牌* 是许多不同产品的制造商。例如，福特是一个生产许多不同车型（例如，福特 F150、福特 Fiesta 等）的品牌。

产品

一个 *产品* 与一个品牌相关联，品牌和产品之间存在一对一和多对一的关系。为了简化，在我们的产品数据库中，一个产品将只有一个产品名称。在福特示例中，一个产品是名为 *Fiesta* 的小型汽车；品牌是 *Ford*。此外，我们数据库中的每个产品将提供多种尺寸和颜色。我们将可用的尺寸和颜色定义为 SKU。

SKU

*SKU* 代表 *库存单位*。SKU 代表店面有售的独立项目。例如，*牛仔裤*可能是一个产品，SKU 可能是 *Jeans, size: medium, color: blue;* 或 *jeans, size: small, color: black*。产品与 SKU 之间存在一对一和多对一的关系。

产品尺寸

一个产品可以有多种尺寸。在这个例子中，我们将考虑只有三种尺寸可供选择：小号、中号和大号。每个 SKU 都有一个与之关联的产品尺寸，因此产品尺寸和 SKU 之间存在一对一和多对一的关系。

产品颜色

一个产品可以有多种颜色。在这个例子中，我们将说我们的库存只有两种颜色：黑色和蓝色。产品颜色和 SKU 之间存在一对一和多对一的关系。

![05-01](img/05-01.png)

图 5.1 产品数据库的实体图

将所有这些放在一起，我们将模拟一个数据库模式，如图 5.1 所示。

现在，让我们使用 SQL 定义一些变量来创建此模式。使用 asyncpg，我们将执行这些语句来创建我们的产品数据库。由于我们的尺寸和颜色是提前知道的，我们还将插入一些记录到 `product_size` 和 `product_color` 表中。我们将在接下来的代码列表中引用这些变量，因此我们不需要重复冗长的 SQL 创建语句。

列表 5.2 产品模式表创建语句

```
CREATE_BRAND_TABLE = \
    """
    CREATE TABLE IF NOT EXISTS brand(
        brand_id SERIAL PRIMARY KEY,
        brand_name TEXT NOT NULL
    );"""

CREATE_PRODUCT_TABLE = \
    """
    CREATE TABLE IF NOT EXISTS product(
        product_id SERIAL PRIMARY KEY,
        product_name TEXT NOT NULL,
        brand_id INT NOT NULL,
        FOREIGN KEY (brand_id) REFERENCES brand(brand_id)
    );"""

CREATE_PRODUCT_COLOR_TABLE = \
    """
    CREATE TABLE IF NOT EXISTS product_color(
        product_color_id SERIAL PRIMARY KEY,
        product_color_name TEXT NOT NULL
    );"""

CREATE_PRODUCT_SIZE_TABLE = \
    """
    CREATE TABLE IF NOT EXISTS product_size(
        product_size_id SERIAL PRIMARY KEY,
        product_size_name TEXT NOT NULL
    );"""

CREATE_SKU_TABLE = \
    """
    CREATE TABLE IF NOT EXISTS sku(
       sku_id SERIAL PRIMARY KEY,
       product_id INT NOT NULL,
       product_size_id INT NOT NULL,
       product_color_id INT NOT NULL,
       FOREIGN KEY (product_id)
       REFERENCES product(product_id),
       FOREIGN KEY (product_size_id)
       REFERENCES product_size(product_size_id),
       FOREIGN KEY (product_color_id)
       REFERENCES product_color(product_color_id)
    );"""

COLOR_INSERT = \
    """
    INSERT INTO product_color VALUES(1, 'Blue');
    INSERT INTO product_color VALUES(2, 'Black');
    """

SIZE_INSERT = \
    """
    INSERT INTO product_size VALUES(1, 'Small');
    INSERT INTO product_size VALUES(2, 'Medium');
    INSERT INTO product_size VALUES(3, 'Large');
    """
```

现在我们有了创建我们的表和插入我们的尺寸和颜色的语句，我们需要一种方法来对这些语句进行查询。

## 5.4 使用 asyncpg 执行查询

要对我们的数据库运行查询，我们首先需要连接到我们的 Postgres 实例并在 Python 之外直接创建数据库。我们可以通过以下语句创建数据库，一旦连接到数据库作为默认的 Postgres 用户：

```
CREATE DATABASE products;
```

您可以通过在命令行中运行 `sudo` `-u` `postgres` `psql` `-c` `"CREATE` `TABLE` `products;"` 来执行此操作。在接下来的示例中，我们假设您已经执行了此语句，因为我们将会直接连接到产品数据库。

现在我们已经创建了我们的产品数据库，我们将连接到它并执行我们的 `create` 语句。连接类有一个名为 `execute` 的协程，我们可以用它逐个运行我们的创建语句。这个协程返回一个字符串，表示 Postgres 返回的查询状态。让我们执行上一节中创建的语句。

列表 5.3 使用 execute 协程运行创建语句

```
import asyncpg
import asyncio

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    statements = [CREATE_BRAND_TABLE,
                  CREATE_PRODUCT_TABLE,
                  CREATE_PRODUCT_COLOR_TABLE,
                  CREATE_PRODUCT_SIZE_TABLE,
                  CREATE_SKU_TABLE,
                  SIZE_INSERT,
                  COLOR_INSERT]

    print('Creating the product database...')
    for statement in statements:
        status = await connection.execute(statement)
        print(status)
    print('Finished creating the product database!')
    await connection.close()

asyncio.run(main())
```

我们首先以与我们的第一个例子类似的方式创建到产品数据库的连接，不同之处在于这里我们连接到产品数据库。一旦我们有了这个连接，我们就开始逐个使用`connection.execute()`执行我们的`CREATE` `TABLE`语句。请注意，`execute()`是一个协程，所以为了运行我们的 SQL，我们需要`await`调用。假设一切正常，每个`execute`语句的状态应该是`CREATE` `TABLE`，每个`insert`语句应该是`INSERT` `0` `1`。最后，我们关闭产品数据库的连接。请注意，在这个例子中，我们在`for`循环中等待每个 SQL 语句，这确保了`INSERT`语句是同步运行的。由于某些表依赖于其他表，我们不能并发运行它们。

这些语句没有与之关联的结果，所以让我们插入一些数据并运行一些简单的选择查询。我们首先插入一些品牌，然后查询它们以确保我们已经正确插入。我们可以使用`execute`协程来插入数据，就像之前一样，我们也可以使用`fetch`协程来运行查询。

列表 5.4 插入和选择品牌

```
import asyncpg
import asyncio
from asyncpg import Record
from typing import List
async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    await connection.execute("INSERT INTO brand VALUES(DEFAULT, 'Levis')")
    await connection.execute("INSERT INTO brand VALUES(DEFAULT, 'Seven')")

    brand_query = 'SELECT brand_id, brand_name FROM brand'
    results: List[Record] = await connection.fetch(brand_query)

    for brand in results:
        print(f'id: {brand["brand_id"]}, name: {brand["brand_name"]}')

    await connection.close()

asyncio.run(main())
```

我们首先将两个品牌插入到`brand`表中。一旦完成，我们使用`connection.fetch`从我们的品牌表中获取所有品牌。一旦这个查询完成，我们将在`results`变量中拥有所有结果。每个结果都将是一个`asyncpg` `Record`对象。这些对象的行为类似于字典；它们允许我们通过传递一个列名和下标语法来访问数据。执行此操作将给出以下输出：

```
id: 1, name: Levis
id: 2, name: Seven
```

在这个例子中，我们将查询的所有数据都提取到一个列表中。如果我们只想获取单个结果，我们可以调用`connection.fetchrow()`，这将返回查询的单个记录。默认的 asyncpg 连接将把查询的所有结果拉入内存，所以目前`fetchrow`和`fetch`之间没有性能差异。在本章的后面，我们将看到如何使用游标与流式结果集一起使用。这些只会一次拉取少量结果到内存中，这对于查询可能返回大量数据的情况来说是一种有用的技术。

这些示例是依次运行查询的，我们本可以使用非 asyncio 数据库驱动程序来获得类似性能。然而，由于我们现在返回的是协程，我们可以使用我们在第四章中学到的 asyncio API 方法来并发执行查询。

## 5.5 使用连接池并发执行查询

asyncio 对于 I/O 密集型操作的真实好处是能够并发运行多个任务。我们需要重复执行且相互独立的查询是我们可以应用并发来提高应用程序性能的好例子。为了演示这一点，让我们假装我们是一个成功的电子商务店面。我们的公司为 1000 个不同的品牌提供 10 万个 SKU。

我们还将假装我们通过合作伙伴销售我们的商品。这些合作伙伴通过我们构建的批量处理过程在给定时间内为成千上万的产品发出请求。连续运行所有这些查询可能会很慢，因此我们希望创建一个应用程序，以并发方式执行这些查询，以确保快速体验。

由于这是一个示例，我们没有 10 万个 SKU，因此我们将首先在我们的数据库中创建一个假的产品和 SKU 记录。我们将为随机品牌和产品随机生成 10 万个 SKU，并将这个数据集作为运行查询的基础。

### 5.5.1 将随机 SKU 插入产品数据库

由于我们不希望我们自己列出品牌、产品和 SKU，我们将随机生成它们。我们将从 1,000 个最常出现的英语单词列表中随机选择名称。为了这个示例，我们假设我们有一个包含这些单词的文本文件，称为 `common_words.txt`。您可以从本书的 GitHub 数据存储库中下载此文件的副本，网址为 [`github.com/concurrency-in-python-with-asyncio/data`](https://github.com/concurrency-in-python-with-asyncio/data)。

我们首先想要做的是插入我们的品牌，因为我们的产品表依赖于 `brand_id` 作为外键。我们将使用 `connection.executemany` 协程来编写参数化 SQL 以插入这些品牌。这将允许我们编写一个 SQL 查询并传递我们想要插入的参数列表，而不是为每个品牌创建一个 `INSERT` 语句。

`executemany` 协程接受一个 SQL 语句和一个包含我们想要插入的值的元组列表。我们可以通过使用 `$1,` `$2` `...` `$N` 语法来参数化 SQL 语句。每个美元符号后面的数字代表我们想要在 SQL 语句中使用的元组的索引。例如，如果我们编写了一个查询 `"INSERT` `INTO` `table` `VALUES($1,` `$2)"` 并且有一个元组列表 `[('a',` `'b'),` `('c',` `'d')]`，这将为我们执行两个插入操作：

```
INSERT INTO table ('a', 'b')
INSERT INTO table ('c', 'd')
```

我们首先将从常见单词列表中生成 100 个随机品牌名称。我们将这个列表作为包含一个值的元组列表返回，这样我们就可以在 `executemany` 协程中使用它。一旦我们创建了此列表，我们只需将参数化的 `INSERT` 语句与这个元组列表一起传递即可。

列表 5.5 插入随机品牌

```
import asyncpg
import asyncio
from typing import List, Tuple, Union
from random import sample

def load_common_words() -> List[str]:
    with open('common_words.txt') as common_words:
        return common_words.readlines()
def generate_brand_names(words: List[str]) -> List[Tuple[Union[str, ]]]:
    return [(words[index],) for index in sample(range(100), 100)]

async def insert_brands(common_words, connection) -> int:
    brands = generate_brand_names(common_words)
    insert_brands = "INSERT INTO brand VALUES(DEFAULT, $1)"
    return await connection.executemany(insert_brands, brands)

async def main():
    common_words = load_common_words()
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    await insert_brands(common_words, connection)

asyncio.run(main())
```

内部，`executemany` 将遍历我们的品牌列表并为每个品牌生成一个 `INSERT` 语句。然后它将一次性执行所有这些 `insert` 语句。这种参数化方法还可以防止我们遭受 SQL 注入攻击，因为输入数据已经被清理。一旦我们运行这个程序，我们的系统中应该会有 100 个带有随机名称的品牌。

现在我们已经看到了如何插入随机品牌，让我们使用同样的技术来插入产品和 SKU。对于产品，我们将创建一个由 10 个随机单词和一个随机品牌 ID 组成的描述。对于 SKU，我们将随机选择一个尺寸、颜色和产品。我们假设我们的品牌 ID 从 1 开始，到 100 结束。

列表 5.6 插入随机产品和 SKU

```
import asyncio
import asyncpg
from random import randint, sample
from typing import List, Tuple
from chapter_05.listing_5_5 import load_common_words

def gen_products(common_words: List[str],
                 brand_id_start: int,
                 brand_id_end: int,
                 products_to_create: int) -> List[Tuple[str, int]]:
    products = []
    for _ in range(products_to_create):
        description = [common_words[index] for index in sample(range(1000), 10)]
        brand_id = randint(brand_id_start, brand_id_end)
        products.append((" ".join(description), brand_id))
    return products

def gen_skus(product_id_start: int,
             product_id_end: int,
             skus_to_create: int) -> List[Tuple[int, int, int]]:
    skus = []
    for _ in range(skus_to_create):
        product_id = randint(product_id_start, product_id_end)
        size_id = randint(1, 3)
        color_id = randint(1, 2)
        skus.append((product_id, size_id, color_id))
    return skus

async def main():
    common_words = load_common_words()
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')

    product_tuples = gen_products(common_words,
                                  brand_id_start=1,
                                  brand_id_end=100,
                                  products_to_create=1000)
    await connection.executemany("INSERT INTO product VALUES(DEFAULT, $1, $2)",
                                 product_tuples)

    sku_tuples = gen_skus(product_id_start=1,
                          product_id_end=1000,
                          skus_to_create=100000)
    await connection.executemany("INSERT INTO sku VALUES(DEFAULT, $1, $2, $3)",
                                 sku_tuples)

    await connection.close()

asyncio.run(main())
```

当我们运行这个列表时，我们应该有一个包含 1,000 个产品和 100,000 个 SKU 的数据库。根据你的机器，这可能需要几秒钟的时间来运行。通过一些连接，我们现在可以查询特定产品的所有可用 SKU。让我们看看对于`product` `id` `100`这个查询会是什么样子：

```
product_query = \
"""
SELECT
p.product_id,
p.product_name,
p.brand_id,
s.sku_id,
pc.product_color_name,
ps.product_size_name
FROM product as p
JOIN sku as s on s.product_id = p.product_id
JOIN product_color as pc on pc.product_color_id = s.product_color_id
JOIN product_size as ps on ps.product_size_id = s.product_size_id
WHERE p.product_id = 100"""
```

当我们执行这个查询时，我们将为每个产品的 SKU 得到一行，我们还将得到尺寸和颜色的正确英文名称，而不是 ID。假设我们一次想要查询很多产品 ID，这为我们提供了一个应用并发的良好机会。我们可能会天真地尝试使用现有的连接和`asyncio.gather`来这样做：

```
async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    print('Creating the product database...')
    queries = [connection.execute(product_query),
               connection.execute(product_query)]
    results = await asyncio.gather(*queries)       
```

然而，如果我们运行这个，我们会遇到一个错误：

```
RuntimeError: readexactly() called while another coroutine is already waiting for incoming data
```

为什么会这样？在 SQL 世界中，一个连接意味着一个套接字连接到我们的数据库。由于我们只有一个连接，并且我们试图并发地读取多个查询的结果，所以我们遇到了错误。我们可以通过创建多个连接到我们的数据库并每个连接执行一个查询来解决这个问题。由于创建连接是资源密集型的，因此当需要时缓存它们以便访问是有意义的。这通常被称为*连接* *池*。

### 5.5.2 创建连接池以并发运行查询

由于我们每次只能在一个连接上运行一个查询，因此我们需要一个机制来创建和管理多个连接。连接池正是为此而设计的。你可以将连接池视为对数据库实例现有连接的缓存。它们包含有限数量的连接，当我们需要运行查询时可以访问这些连接。

使用连接池，我们在需要运行查询时*获取*连接。获取一个连接意味着我们向池询问：“池目前是否有可用的连接？如果有，给我一个，这样我就可以运行我的查询了。”连接池促进了这些连接的复用以执行查询。换句话说，一旦从池中获取连接来运行查询并且该查询完成，我们就将其“返回”或“释放”回池，供其他人使用。这很重要，因为与数据库建立连接是耗时的。如果我们必须为每个想要运行的查询创建一个新的连接，那么我们应用程序的性能会迅速下降。

由于连接池中连接数量有限，我们可能需要等待一段时间才能有一个连接变得可用，因为其他连接可能正在使用中。这意味着连接获取是一个可能需要时间才能完成的操作。如果我们池中有 10 个连接，每个都在使用中，而我们请求另一个，我们需要等待直到这 10 个连接中的 1 个变得可用以执行我们的查询。

为了说明这在 asyncio 中的工作方式，让我们想象我们有一个包含两个连接的连接池。让我们再想象我们有三个协程，每个都运行一个查询。我们将这些三个协程作为任务并发运行。以这种方式设置连接池，尝试运行查询的前两个协程将获取两个可用的连接并开始运行它们的查询。在这个过程中，第三个协程将等待一个连接变得可用。当第一个两个协程中的任何一个完成其查询的运行时，它将释放其连接并将其返回到池中。这使得第三个协程能够获取它并开始使用它来运行其查询（图 5.2）。

![05-02](img/05-02.png)

图 5.2 协程 1 和 2 在协程 3 等待连接时获取连接以运行它们的查询。一旦协程 1 或 2 完成，协程 3 将能够使用新释放的连接并执行其查询。

在这个模型中，我们最多可以同时运行两个查询。通常，连接池会更大一些，以允许更多的并发。在我们的示例中，我们将使用一个包含六个连接的连接池，但您想要使用的实际数量取决于您的数据库和应用程序运行的硬件。在这种情况下，您需要基准测试哪种连接池大小最适合。请记住，更大的不一定更好，但这是一个更大的话题。

现在我们已经了解了连接池的工作原理，我们如何使用 asyncpg 创建一个？asyncpg 公开了一个名为`create_pool`的协程来完成这个任务。我们使用这个而不是我们之前用来建立数据库连接的`connect`函数。当我们调用`create_pool`时，我们将指定我们希望在池中创建的连接数量。我们将使用`min_size`和`max_size`参数来完成这个操作。`min_size`参数指定了我们连接池中的最小连接数。这意味着一旦我们设置了池，我们就保证池中已经建立了这个数量的连接。`max_size`参数指定了我们希望在池中的最大连接数，这决定了我们可以拥有的最大连接数。如果我们没有足够的连接可用，当新连接不会使池大小超过`max_size`中设置的值时，池将为我们创建一个新的连接。在我们的第一个示例中，我们将这两个值都设置为六。这保证了我们始终有六个可用的连接。

asyncpg 连接池是*异步上下文管理器*，这意味着我们必须使用`async` `with`语法来创建一个池。一旦我们建立了一个池，我们可以使用`acquire`协程来获取连接。这个协程将暂停执行，直到我们有可用的连接。一旦我们有了连接，我们就可以使用它来执行我们想要的任何 SQL 查询。获取连接也是一个异步上下文管理器，当我们在完成后将连接返回到池中，所以我们需要像创建池时那样使用`async` `with`语法。使用这种方法，我们可以重写我们的代码以并发运行多个查询。

列表 5.7 建立连接池并并发运行查询

```
import asyncio
import asyncpg

product_query = \
    """
SELECT
p.product_id,
p.product_name,
p.brand_id,
s.sku_id,
pc.product_color_name,
ps.product_size_name
FROM product as p
JOIN sku as s on s.product_id = p.product_id
JOIN product_color as pc on pc.product_color_id = s.product_color_id
JOIN product_size as ps on ps.product_size_id = s.product_size_id
WHERE p.product_id = 100"""

async def query_product(pool):
    async with pool.acquire() as connection:
        return await connection.fetchrow(product_query)

async def main():
    async with asyncpg.create_pool(host='127.0.0.1',
                                   port=5432,
                                   user='postgres',
                                   password='password',
                                   database='products',
                                   min_size=6,
                                   max_size=6) as pool:    ❶

        await asyncio.gather(query_product(pool),
                             query_product(pool))          ❷

asyncio.run(main())
```

❶ 创建一个包含六个连接的连接池。

❷ 并发执行两个产品查询。

在前面的列表中，我们首先创建了一个包含六个连接的连接池。然后我们创建了两个查询协程对象，并使用`asyncio.gather`将它们安排为并发运行。在我们的`query_product`协程中，我们首先使用`pool.acquire()`从池中获取一个连接。这个协程将暂停运行，直到从连接池中可用一个连接。我们使用`async` `with`块来做这件事；这将确保一旦我们离开该块，连接将被返回到池中。这是很重要的，因为我们如果不这样做，可能会耗尽连接，最终导致应用程序永远挂起，等待永远不会出现的连接。一旦我们获取了一个连接，我们就可以像之前示例中那样运行我们的查询。

我们可以将这个例子扩展到运行 10,000 个查询，通过创建 10,000 个不同的查询协程对象。为了使这个例子更有趣，我们将编写一个同步运行查询的版本，并比较它们所需的时间。

列表 5.8 同步查询与并发

```
import asyncio
import asyncpg
from util import async_timed

product_query = \
    """
SELECT
p.product_id,
p.product_name,
p.brand_id,
s.sku_id,
pc.product_color_name,
ps.product_size_name
FROM product as p
JOIN sku as s on s.product_id = p.product_id
JOIN product_color as pc on pc.product_color_id = s.product_color_id
JOIN product_size as ps on ps.product_size_id = s.product_size_id
WHERE p.product_id = 100"""

async def query_product(pool):
    async with pool.acquire() as connection:
        return await connection.fetchrow(product_query)

@async_timed()
async def query_products_synchronously(pool, queries):
    return [await query_product(pool) for _ in range(queries)]

@async_timed()
async def query_products_concurrently(pool, queries):
    queries = [query_product(pool) for _ in range(queries)]
    return await asyncio.gather(*queries)

async def main():
    async with asyncpg.create_pool(host='127.0.0.1',
                                   port=5432,
                                   user='postgres',
                                   password='password',
                                   database='products',
                                   min_size=6,
                                   max_size=6) as pool:
        await query_products_synchronously(pool, 10000)
        await query_products_concurrently(pool, 10000)

asyncio.run(main())
```

在`query_products_synchronously`中，我们在列表推导式中放入了一个`await`，这将强制每个`query_product`调用按顺序运行。然后，在`query_products_concurrently`中，我们创建了一个我们想要运行的协程列表，并使用`gather`并发运行它们。在主协程中，我们使用 10,000 个查询分别运行我们的同步和并发版本。虽然具体结果可能会根据你的硬件有很大差异，但并发版本的速度几乎是串行版本的五倍：

```
starting <function query_products_synchronously at 0x1219ea1f0> with args (<asyncpg.pool.Pool object at 0x12164a400>, 10000) {}
finished <function query_products_synchronously at 0x1219ea1f0> in 21.8274 second(s)
starting <function query_products_concurrently at 0x1219ea310> with args (<asyncpg.pool.Pool object at 0x12164a400>, 10000) {}
finished <function query_products_concurrently at 0x1219ea310> in 4.8464 second(s)
```

这样的改进意义重大，但如果我们需要更高的吞吐量，我们还可以进行更多改进。由于我们的查询相对较快，这段代码是 CPU 密集型与 I/O 密集型的混合。在第六章中，我们将看到如何从这个设置中挤出更多的性能。

到目前为止，我们已经看到了在没有失败的情况下如何将数据插入到我们的数据库中。但是，如果我们正在插入产品过程中遇到失败，会发生什么？我们不希望数据库中出现不一致的状态，因此这就是数据库事务发挥作用的地方。接下来，我们将看到如何使用异步上下文管理器来获取和管理事务。

## 5.6 使用 asyncpg 管理事务

事务是许多数据库中的一个核心概念，它满足 ACID（原子性、一致性、隔离性、持久性）属性。一个 *事务* 由一个或多个作为单个原子单元执行的 SQL 语句组成。如果我们执行事务内的语句时没有发生错误，我们将 *提交* 语句到数据库，使任何更改成为数据库的永久部分。如果有任何错误，我们将 *回滚* 语句，就好像它们从未发生过一样。在我们的产品数据库的上下文中，如果我们尝试插入一个重复的品牌，或者如果我们违反了我们设置的数据库约束，我们可能需要回滚一组更新。

在 asyncpg 中，处理事务的最简单方法是通过使用 `connection .transaction` 异步上下文管理器来启动它们。然后，如果在 `async` `with` 块中发生异常，事务将自动回滚。如果一切执行成功，它将自动提交。让我们看看如何创建一个事务并执行两个简单的 `insert` 语句来添加几个品牌。

列表 5.9 创建事务

```
import asyncio
import asyncpg

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    async with connection.transaction():                      ❶
        await connection.execute("INSERT INTO brand "
                                 "VALUES(DEFAULT, 'brand_1')")
        await connection.execute("INSERT INTO brand "
                                 "VALUES(DEFAULT, 'brand_2')")

    query = """SELECT brand_name FROM brand
                WHERE brand_name LIKE 'brand%'"""
    brands = await connection.fetch(query)                    ❷
    print(brands)

    await connection.close()

asyncio.run(main())
```

❶ 开始数据库事务。

❷ 选择品牌以确保我们的事务已提交。

假设我们的事务成功提交，我们应该看到 `[<Record brand_name='brand_1'>, <Record brand_name='brand_2'>]` 打印到控制台。这个例子假设运行两个 `insert` 语句时没有错误，并且一切都被成功提交。为了演示回滚发生时会发生什么，让我们强制一个 SQL 错误。为了测试这一点，我们将尝试插入两个具有相同主 `key` `id` 的品牌。我们的第一个插入将成功，但我们的第二个插入将引发重复键错误。

列表 5.10 处理事务中的错误

```
import asyncio
import logging
import asyncpg

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    try:
        async with connection.transaction():
            insert_brand = "INSERT INTO brand VALUES(9999, 'big_brand')"
            await connection.execute(insert_brand)
            await connection.execute(insert_brand)            ❶
    except Exception:
        logging.exception('Error while running transaction')  ❷
    finally:
        query = """SELECT brand_name FROM brand
                    WHERE brand_name LIKE 'big_%'"""
        brands = await connection.fetch(query)                ❸
        print(f'Query result was: {brands}')

        await connection.close()

asyncio.run(main())
```

❶ 这个插入语句会因为重复的主键而出错。

❷ 如果发生异常，记录错误。

❸ 选择品牌以确保我们没有插入任何内容。

在以下代码中，我们的第二个 `insert` 语句抛出了一个错误。这导致以下输出：

```
ERROR:root:Error while running transaction
Traceback (most recent call last):
  File "listing_5_10.py", line 16, in main
    await connection.execute("INSERT INTO brand "
  File "asyncpg/connection.py", line 272, in execute
    return await self._protocol.query(query, timeout)
  File "asyncpg/protocol/protocol.pyx", line 316, in query
asyncpg.exceptions.UniqueViolationError: duplicate key value violates unique constraint "brand_pkey"
DETAIL:  Key (brand_id)=(9999) already exists.
Query result was: []
```

我们首先检索了一个异常，因为我们尝试插入一个重复的键，然后看到我们的 `select` 语句的结果为空，这表明我们成功回滚了事务。

### 5.6.1 嵌套事务

asyncpg 还通过 Postgres 的一个名为*保存点*的功能支持*嵌套事务*的概念。保存点是通过 Postgres 中的`SAVEPOINT`命令定义的。当我们定义一个保存点时，我们可以回滚到那个保存点，并且在此保存点之后执行的任何查询都将回滚，但在此保存点之前成功执行的任何查询则不会回滚。

在 asyncpg 中，我们可以在现有事务中调用`connection.transaction`上下文管理器来创建一个保存点。然后，如果这个内部事务中发生任何错误，它将被回滚，但外部事务不受影响。让我们通过在一个事务中插入一个品牌，然后在嵌套事务中尝试插入一个已经存在于我们数据库中的颜色来尝试这个方法。

列表 5.11 一个嵌套事务

```
import asyncio
import asyncpg
import logging

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    async with connection.transaction():
        await connection.execute("INSERT INTO brand VALUES(DEFAULT, 'my_new_brand')")

        try:
            async with connection.transaction():
                await connection.execute("INSERT INTO product_color VALUES(1, 'black')")
        except Exception as ex:
            logging.warning('Ignoring error inserting product color', exc_info=ex)

    await connection.close()

asyncio.run(main())
```

当我们运行这段代码时，我们的第一个`INSERT`语句成功执行，因为我们数据库中还没有这个品牌。我们的第二个`INSERT`语句因为重复键错误而失败。由于这个第二个插入语句在一个事务中，我们捕获并记录了异常，尽管有错误，但我们的外部事务没有被回滚，品牌被正确插入。如果我们没有嵌套事务，第二个插入语句也会回滚我们的品牌插入。

### 5.6.2 手动管理事务

到目前为止，我们一直使用异步上下文管理器来处理提交和回滚我们的事务。由于这比我们自己管理事物更简洁，所以通常是最好的方法。然而，我们可能会发现自己处于需要手动管理事务的情况。例如，我们可能希望在回滚时执行自定义代码，或者我们可能希望在除异常之外的条件回滚。

要手动管理一个事务，我们可以在上下文管理器之外使用由`connection.transaction`返回的事务管理器。当我们这样做时，我们需要手动调用它的`start`方法来启动一个事务，然后在成功时调用`commit`，在失败时调用`rollback`。让我们通过重写我们的第一个示例来看看如何做。

列表 5.12 手动管理事务

```
import asyncio
import asyncpg
from asyncpg.transaction import Transaction

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    transaction: Transaction = connection.transaction()          ❶
    await transaction.start()                                    ❷
    try:
        await connection.execute("INSERT INTO brand "
                                 "VALUES(DEFAULT, 'brand_1')")
        await connection.execute("INSERT INTO brand "
                                 "VALUES(DEFAULT, 'brand_2')")
    except asyncpg.PostgresError:
        print('Errors, rolling back transaction!')
        await transaction.rollback()                             ❸
    else:
        print('No errors, committing transaction!')
        await transaction.commit()                               ❹

    query = """SELECT brand_name FROM brand
                WHERE brand_name LIKE 'brand%'"""
    brands = await connection.fetch(query)
    print(brands)

    await connection.close()

asyncio.run(main())
```

❶ 创建一个事务实例。

❷ 启动事务。

❸ 如果有异常，回滚。

❹ 如果没有异常，提交。

我们首先使用与 async 上下文管理器语法相同的调用方法创建一个事务，但这次我们存储这个调用返回的 `Transaction` 实例。将这个类视为我们事务的管理器，因为有了这个，我们将能够执行所需的任何提交和回滚。一旦我们有了事务实例，我们就可以调用 `start` 协程。这将执行一个查询以在 Postgres 中启动事务。然后，在 `try` 块中，我们可以执行任何我们想要的查询。在这种情况下，我们插入两个品牌。如果有任何 INSERT 语句出错，我们将遇到 `except` 块，并通过调用 `rollback` 协程回滚事务。如果没有错误，我们调用 `commit` 协程，这将结束事务，并将事务中的任何更改永久保存在数据库中。

到目前为止，我们一直在一次性将所有查询结果拉入内存的方式运行我们的查询。这对于许多应用来说是合理的，因为许多查询会返回小的结果集。然而，我们可能遇到的情况是处理一个可能不会一次性放入内存的大结果集。在这些情况下，我们可能希望流式传输结果以避免对系统的随机访问内存（RAM）造成压力。接下来，我们将探讨如何使用 asyncpg 来实现这一点，并在过程中介绍异步生成器。

## 5.7 异步生成器和流式结果集

asyncpg 默认 `fetch` 实现的一个缺点是它会将我们从任何查询中获取的所有数据拉入内存。这意味着如果我们有一个返回数百万行的查询，我们将尝试将整个集合从数据库传输到请求的机器。回到我们的产品数据库示例，假设我们更加成功，有数十亿个产品可用。我们很可能会有一些查询会返回非常大的结果集，这可能会损害性能。

当然，我们可以在查询中应用 `LIMIT` 语句并分页，这对于许多应用来说是有意义的，如果不是大多数应用。然而，这种方法存在开销，因为我们可能需要多次发送相同的查询，这可能会给数据库带来额外的压力。如果我们发现自己受到这些问题的阻碍，那么在需要时仅对特定查询进行流式处理可能是有意义的。这将减少我们应用层的内存消耗，同时减轻数据库的负载。然而，这也意味着需要通过网络到数据库进行更多的往返。

Postgres 支持通过 *游标* 概念进行流式查询结果。将游标视为我们在迭代结果集时当前所在位置的指针。当我们从流式查询中获取单个结果时，我们将游标向前推进到下一个元素，依此类推，直到没有更多结果为止。

使用 asyncpg，我们可以直接从连接中获取游标，然后我们可以使用它来执行流式查询。asyncpg 中的游标使用了一个我们尚未使用的异步特性，称为*异步生成器*。异步生成器异步地逐个生成结果，类似于常规 Python 生成器。它们还允许我们使用特殊的`for`循环语法来遍历我们得到的结果。为了完全理解这是如何工作的，我们将首先介绍异步生成器以及`async` `for`语法来循环这些生成器。

### 5.7.1 异步生成器的介绍

许多开发者对同步 Python 世界中的生成器很熟悉。生成器是“四人帮”在 1994 年出版的《设计模式：可复用面向对象软件元素》一书中使迭代器设计模式闻名的一种实现。这种模式允许我们“懒加载”地定义数据序列，并逐个元素遍历它们。这对于可能非常大的数据序列很有用，我们不需要一次性将所有内容存储在内存中。

一个简单的同步生成器是一个包含`yield`语句而不是`return`语句的正常 Python 函数。例如，让我们看看如何创建和使用生成器来返回正整数，从零开始直到指定的结束。

列表 5.13 一个同步生成器

```
def positive_integers(until: int):
    for integer in range(until):
        yield integer

positive_iterator = positive_integers(2)

print(next(positive_iterator))
print(next(positive_iterator))
```

在前面的列表中，我们创建了一个函数，该函数接受一个整数，我们希望对其进行计数。然后我们启动一个循环，直到达到指定的结束整数。然后，在循环的每次迭代中，我们`yield`序列中的下一个整数。当我们调用`positive_integers(2)`时，我们不会返回整个列表，甚至不会在我们的方法中运行循环。实际上，如果我们检查`positive_iterator`的类型，我们会得到`<class `'generator'>`。

然后，我们使用`next`实用函数遍历我们的生成器。每次我们调用`next`，这将在`positive_integers`中触发一次`for`循环的迭代，给我们每个迭代的`yield`语句的结果。因此，列表 5.13 中的代码将打印`0`和`1`到控制台。我们也可以使用带有生成器的`for`循环来遍历生成器中的所有值，而不是使用`next`。

这适用于同步方法，但如果我们想使用协程异步地生成一系列值怎么办？使用我们的数据库示例，如果我们想生成从数据库“懒加载”的一系列行，怎么办？我们可以使用 Python 的异步生成器和特殊的`async` `for`语法来做这件事。为了演示一个简单的异步生成器，让我们从我们的正整数示例开始，但引入一个需要几秒钟才能完成的协程调用。我们将使用第二章中的`delay`函数来做这个示例。

列表 5.14 一个简单的异步生成器

```
import asyncio
from util import delay, async_timed

async def positive_integers_async(until: int):
    for integer in range(1, until):
        await delay(integer)
        yield integer

@async_timed()
async def main():
    async_generator = positive_integers_async(3)
    print(type(async_generator))
    async for number in async_generator:
        print(f'Got number {number}')

asyncio.run(main())
```

运行上述列表，我们将看到类型不再是普通的生成器，而是`<class `'async_generator'`>`，一个异步生成器。异步生成器与普通生成器的不同之处在于，它不是生成普通 Python 对象作为元素，而是生成我们可以等待直到获取结果的协程。正因为如此，我们的普通 for 循环和`next`函数不能与这些类型的生成器一起使用。相反，我们有特殊的语法`async` `for`来处理这些类型的生成器。在这个例子中，我们使用这种语法来遍历`positive_integers_async`。

此代码将打印数字 1 和 2，在返回第一个数字前等待 1 秒，在返回第二个数字前等待 2 秒。请注意，这并不是在并发运行生成的协程；相反，它是在一系列中逐个生成和等待这些协程。

### 5.7.2 使用流式光标与异步生成器

异步生成器的概念与流式数据库光标的概念很好地结合在一起。使用这些生成器，我们将能够使用简单的`for`循环语法逐行获取数据。要使用 asyncpg 进行流式处理，我们首先需要开始一个事务，因为 Postgres 要求使用光标时必须这样做。一旦我们开始了一个事务，我们就可以在`Connection`类上调用`cursor`方法来获取一个光标。当我们调用`cursor`方法时，我们将传递我们想要流式传输的查询。此方法将返回一个异步生成器，我们可以使用它一次流式传输一个结果。

为了熟悉如何进行此操作，让我们运行一个查询以从我们的数据库中获取所有产品，并使用光标。然后我们将使用`async` `for`语法逐个从结果集中获取元素。

列表 5.15 逐个流式传输结果

```
import asyncpg
import asyncio
import asyncpg

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')

    query = 'SELECT product_id, product_name FROM product'
    async with connection.transaction():
        async for product in connection.cursor(query):
            print(product)

    await connection.close()

asyncio.run(main())
```

上述列表将逐个打印出我们的所有产品。尽管我们在这个表中放入了 1,000 个产品，但我们一次只会将几个拉入内存。在撰写本文时，为了减少网络流量，光标默认一次预取 50 条记录。我们可以通过设置`prefetch`参数来更改此行为，以预取我们想要的任何数量的元素。

我们还可以使用这些光标在结果集中跳转，并一次获取任意数量的行。让我们通过从我们刚才使用的查询中间获取一些记录来查看如何做到这一点。

列表 5.16 移动光标并获取记录

```
import asyncpg
import asyncio

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    async with connection.transaction():
        query = 'SELECT product_id, product_name from product'
        cursor = await connection.cursor(query)                 ❶
        await cursor.forward(500)                               ❷
        products = await cursor.fetch(100)                      ❸
        for product in products:
            print(product)

    await connection.close()

asyncio.run(main())
```

❶ 为查询创建一个光标。

❷ 将光标向前移动 500 条记录。

❸ 获取下 100 条记录。

前面的代码列表将首先为我们的查询创建一个游标。请注意，我们像协程一样在 `await` 语句中使用它，而不是异步生成器；这是因为在一个异步生成器中，游标既是异步生成器也是可等待的。在大多数情况下，这类似于使用异步生成器，但在以这种方式创建游标时，预取行为会有所不同。使用这种方法，我们无法设置预取值。这样做会引发一个 `InterfaceError`。

一旦我们有了游标，我们就使用它的 `forward` 协程方法在结果集中前进。这将有效地跳过我们产品表中的前 500 条记录。一旦我们移动了游标，我们就获取下一个 100 个产品并将它们逐个打印到控制台。

这些类型的游标默认情况下是不可滚动的，这意味着我们只能向前移动结果集。如果您想使用可以向前和向后移动的可滚动游标，您需要手动执行 `DECLARE` `...` `SCROLL` `CURSOR` SQL 语句来实现（您可以在 Postgres 文档中了解更多关于如何做到这一点的信息，请参阅[`www.postgresql.org/docs/current/plpgsql-cursors.html`](https://www.postgresql.org/docs/current/plpgsql-cursors.html)）。

如果我们有一个非常大的结果集，并且不想让整个集合驻留在内存中，这两种技术都是有用的。我们在列表 5.16 中看到的 `async` `for` 循环对于遍历整个集合是有用的，而创建一个游标并使用 `fetch` 协程方法对于获取一批记录或跳过一组记录是有用的。

然而，如果我们只想在预取的同时检索固定数量的元素，并且仍然使用 `async` `for` 循环，那该怎么办呢？我们可以在我们的 `async` `for` 循环中添加一个计数器，在看到一定数量的元素后退出，但如果我们需要在代码中经常这样做，这并不是特别可重用的。为了使这个过程更容易，我们可以构建自己的异步生成器。我们将这个生成器称为 `take`。这个生成器将接受一个异步生成器和我们要提取的元素数量。让我们来研究一下如何创建这个生成器，并从结果集中获取前五个元素。

列表 5.17 使用异步生成器获取特定数量的元素

```
import asyncpg
import asyncio

async def take(generator, to_take: int):
    item_count = 0
    async for item in generator:
        if item_count > to_take - 1:
            return
        item_count = item_count + 1
        yield item

async def main():
    connection = await asyncpg.connect(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       database='products',
                                       password='password')
    async with connection.transaction():
        query = 'SELECT product_id, product_name from product'
        product_generator = connection.cursor(query)
        async for product in take(product_generator, 5):
            print(product)

        print('Got the first five products!')

    await connection.close()

asyncio.run(main())
```

我们的 `take` 异步生成器使用 `item_count` 跟踪到目前为止我们已经看到了多少项。然后我们进入一个 `async_for` 循环并 `yield` 我们看到的每个记录。一旦我们 `yield`，我们就检查 `item_count` 来看我们是否已经 `yield` 了调用者请求的项数。如果我们已经 `yield` 了，我们就 `return`，这会结束异步生成器。在我们的主协程中，我们可以在正常的异步 `for` 循环中使用 `take`。在这个例子中，我们使用它来请求游标的前五个元素，得到以下输出：

```
<Record product_id=1 product_name='among paper foot see shoe ride age'>
<Record product_id=2 product_name='major wait half speech lake won't'>
<Record product_id=3 product_name='war area speak listen horse past edge'>
<Record product_id=4 product_name='smell proper force road house planet'>
<Record product_id=5 product_name='ship many dog fine surface truck'>
Got the first five products!
```

虽然我们已经在代码中自行定义了这一点，但一个开源库*aiostream*提供了处理异步生成器的这个功能以及更多。你可以在[aiostream.readthedocs.io](http://aiostream.readthedocs.io)查看这个库的文档。

## 摘要

在本章中，我们学习了使用异步数据库连接在 Postgres 中创建和选择记录的基础知识。现在你应该能够运用这些知识来创建并发数据库客户端。

+   我们学习了如何使用 asyncpg 连接到 Postgres 数据库。

+   我们学习了如何使用各种 asyncpg 协程来创建表、插入记录和执行单个查询。

+   我们学习了如何使用 asyncpg 创建连接池。这允许我们使用 asyncio 的 API 方法，如`gather`，同时运行多个查询。通过这种方式，我们可以通过并行运行查询来潜在地加快我们的应用程序的速度。

+   我们学习了如何使用 asyncpg 管理事务。事务允许我们在失败的结果下回滚对数据库所做的任何更改，即使在发生意外情况时也能保持数据库的一致状态。

+   我们学习了如何创建异步生成器以及如何使用它们进行流式数据库连接。我们可以将这两个概念结合起来处理无法一次性全部放入内存的大数据集。
