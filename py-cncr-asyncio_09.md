# 9 Web 应用程序

本章涵盖

+   使用 aiohttp 创建 Web 应用程序

+   异步服务器网关接口（ASGI）

+   使用 Starlette 创建 ASGI Web 应用程序

+   使用 Django 的异步视图

Web 应用程序为我们在互联网上使用的绝大多数网站提供动力。如果你曾作为拥有互联网存在感的公司的开发者工作，你可能在你的职业生涯中某个时刻参与过 Web 应用程序的开发。在同步 Python 的世界中，这意味着你使用过 Flask、Bottle 或极其流行的 Django 等框架。除了 Django 的较新版本之外，这些 Web 框架并不是为了与 asyncio 无缝工作而构建的。因此，当我们的 Web 应用程序执行可以并行化的工作，例如查询数据库或调用其他 API 时，我们除了多线程或多进程之外没有其他选择。这意味着我们需要探索与 asyncio 兼容的新框架。

在本章中，我们将了解一些流行的异步 Web 框架。我们首先将看到如何使用我们已经处理过的框架 aiohttp 来构建异步 RESTful API。然后，我们将了解异步服务器网关接口（ASGI），它是 WSGI（Web 服务器网关接口）的异步替代品，也是许多 Web 应用程序运行的方式。使用 ASGI 和 Starlette，我们将构建一个简单的支持 WebSocket 的 REST API。我们还将探讨使用 Django 的异步视图。在扩展时，Web 应用程序的性能始终是一个考虑因素，因此我们还将通过使用负载测试工具进行基准测试来查看性能数据。

## 9.1 使用 aiohttp 创建 REST API

之前，我们使用 aiohttp 作为 HTTP 客户端，向 Web 应用程序发送数千个并发 Web 请求。aiohttp 不仅支持作为 HTTP 客户端，还具有创建异步 Web 应用程序服务器的功能。

### 9.1.1 什么是 REST？

REST 是 *表示状态转移* 的缩写。它是现代 Web 应用程序开发中广泛使用的一种范式，尤其是在与 React 和 Vue 等框架的单页应用程序结合使用时。REST 为我们提供了一种无状态的、结构化的方式来设计我们的 Web API，而无需考虑客户端技术。REST API 应该能够与从手机到浏览器的任何数量的客户端进行交互，而且唯一需要改变的是数据在客户端的展示方式。

REST 中的关键概念是*资源*。资源通常是任何可以用名词表示的东西。例如，客户、产品或账户可以是 RESTful 资源。我们刚刚列出的资源引用单个客户或产品。资源也可以是集合，例如，“客户”或“产品”，我们可以通过某些唯一标识符访问这些集合的单例。单例也可能有子资源。例如，一个客户可能有一个喜欢的产品的列表。让我们看看几个 REST API，以更好地理解：

```
customers
customers/{id}
customers/{id}/favorites
```

我们这里有三个 REST API 端点。我们的第一个端点`customers`引用客户集合。作为此 API 的消费者，我们预计这将返回客户列表（这可能分页，因为它可能是一个大型集合）。我们的第二个端点引用单个客户，并接受一个`id`参数。如果我们用整数 ID 唯一标识客户，调用`customers/1`将给我们 ID 为 1 的客户的数据。我们的最后一个端点是一个子实体的例子。一个客户可能有一个喜欢的产品的列表，这使得喜欢列表成为客户的一个子实体。调用`customers/1/favorites`将返回 ID 为 1 的客户喜欢的列表。

我们将设计我们的 REST API，使其返回 JSON，因为这是典型的做法，尽管我们可以选择任何适合我们需求的格式。REST API 有时可以通过 HTTP 头部的内容协商支持多种数据表示。

尽管对 REST 的所有细节进行深入研究超出了本书的范围，但 REST 的博士论文的作者是一个了解这些概念的好地方。它可在[`mng.bz/1jAg`](http://mng.bz/1jAg)找到。

### 9.1.2 aiohttp 服务器基础

让我们开始创建一个简单的“hello world”风格的 API，使用 aiohttp。我们将从创建一个简单的`GET`端点开始，该端点将以 JSON 格式提供关于时间和日期的一些基本数据。我们将我们的端点命名为`/time`，并期望它返回月份、日期和当前时间。

aiohttp 在`web`模块中提供了 Web 服务器功能。一旦我们导入这个模块，我们就可以使用`RouteTableDef`定义端点（在 aiohttp 中称为*路由*），`RouteTableDef`提供了一个装饰器，允许我们指定请求类型（`GET`、`POST`等）和表示端点名称的字符串。然后我们可以使用`RouteTableDef`装饰器来装饰当调用该端点时将执行的协程。在这些装饰的协程内部，我们可以执行我们想要的任何应用程序逻辑，然后向客户端返回数据。

仅凭创建这些端点本身并不能起到任何作用，我们仍然需要启动 Web 应用程序来提供路由服务。我们通过首先创建一个`Application`实例，添加来自我们的`RouteTableDef`的路由，然后运行应用程序来实现这一点。

列表 9.1 当前时间端点

```
from aiohttp import web
from datetime import datetime
from aiohttp.web_request import Request
from aiohttp.web_response import Response

routes = web.RouteTableDef()

@routes.get('/time')                    ❶
async def time(request: Request) -> Response:
    today = datetime.today()

    result = {
        'month': today.month,
        'day': today.day,
        'time': str(today.time())
    }

    return web.json_response(result)    ❷

app = web.Application()                 ❸
app.add_routes(routes)
web.run_app(app)
```

❶ 创建一个时间 GET 端点；当客户端调用此端点时，时间协程将运行。

❷ 将结果字典转换为 JSON 响应。

❸ 创建 Web 应用程序，注册路由，并运行应用程序。

在前面的列表中，我们首先创建了一个时间端点。`@routes.get('/time')` 指定当客户端对 `/time` URI 执行 `HTTP GET` 请求时，装饰的协程将执行。在我们的 `time` 协程中，我们获取月份、日期和时间并将其存储在字典中。然后我们调用 `web.json_response`，它将字典序列化为 JSON 格式。它还配置了我们发送回的 HTTP 响应。特别是，它将状态码设置为 `200`，将内容类型设置为 `'application/json'`。

然后，我们创建 Web 应用程序并启动它。首先，我们创建一个 `Application` 实例并调用 `add_routes`。这注册了我们创建的所有装饰器与 Web 应用程序。然后我们调用 `run_app`，它启动了 Web 服务器。默认情况下，这将在 localhost 的 8080 端口启动 Web 服务器。

当我们运行这个程序时，我们可以通过在网页浏览器中访问 `localhost:8080/time` 或者使用命令行工具，例如 cURL 或 Wget 来测试它。让我们用 cURL 来测试一下，运行 `curl -i localhost:8080/time`，你应该会看到以下内容：

```
HTTP/1.1 200 OK
Content-Type: application/json; charset=utf-8
Content-Length: 51
Date: Mon, 23 Nov 2020 16:35:32 GMT
Server: Python/3.9 aiohttp/3.6.2

{"month": 11, "day": 23, "time": "11:35:32.033271"}
```

这表明我们已成功使用 aiohttp 创建了第一个端点！你可能已经注意到，从我们的代码列表中，我们的 `time` 协程有一个名为 `request` 的单个参数。虽然在这个例子中我们不需要使用它，但它很快就会变得很重要。这个数据结构包含了客户端发送的 Web 请求的信息，例如请求体、查询参数等。为了查看请求中的头部信息，在 `time` 协程中某处添加 `print(request.headers)`，你应该会看到类似以下的内容：

```
<CIMultiDictProxy('Host': 'localhost:8080', 'User-Agent': 'curl/7.64.1', 'Accept': '*/*')>
```

### 9.1.3 连接到数据库并返回结果

虽然我们的时间端点展示了基本概念，但大多数 Web 应用程序并不这么简单。我们通常需要连接到数据库，如 Postgres 或 Redis，并且可能需要与其他 REST API 通信，例如，如果我们查询或更新我们使用的供应商 API。

要了解如何做这件事，我们将围绕第五章中的电子商务店面数据库构建一个 REST API。具体来说，我们将设计一个 REST API 来从数据库中获取现有产品以及创建新的产品。

我们首先需要做的是创建到数据库的连接。由于我们预计应用程序将有许多并发用户，使用连接池而不是单个连接更为合理。问题变成了：我们可以在哪里创建和存储连接池，以便我们的应用程序端点方便使用？

要回答我们可以在哪里存储连接池的问题，我们首先需要回答一个更广泛的问题：在哪里可以存储 aiohttp 应用程序中的共享应用数据。然后我们将使用这个机制来持有连接池的引用。

为了存储共享数据，aiohttp 的 `Application` 类充当字典。例如，如果我们有一些共享字典，我们希望所有路由都可以访问，我们可以在应用程序中按如下方式存储它：

```
app = web.Application()
app['shared_dict'] = {'key' : 'value'}
```

现在，我们可以通过执行 `app['shared_dict']` 来访问共享字典。接下来，我们需要弄清楚如何在路由内部访问应用程序。我们可以使应用程序实例全局化，但 aiohttp 提供了一种更好的方法，即通过 `Request` 类。我们路由接收到的每个请求都将通过 `app` 字段有一个对应用程序实例的引用，这使得我们能够轻松访问任何共享数据。例如，获取共享字典并将其作为响应返回可能看起来像以下这样：

```
@routes.get('/')
async def get_data(request: Request) -> Response:
    shared_data = request.app['shared_dict']
    return web.json_response(shared_data)
```

一旦我们创建了它，我们将使用这种范式来存储和检索我们的数据库连接池。现在我们决定创建连接池的最佳位置。我们无法在创建应用程序实例时轻松地这样做，因为这发生在任何协程之外，我们无法使用所需的 `await` 表达式。

aiohttp 在应用程序实例上提供了一个名为 `on_startup` 的信号处理程序来处理此类设置任务。你可以将其视为在启动应用程序时将执行的协程列表。我们可以通过调用 `app.on_startup.append(coroutine)` 来将协程添加到启动时运行。我们添加到 `on_startup` 的每个协程都有一个单一参数：`Application` 实例。一旦我们实例化了它，我们就可以将我们的数据库池存储在这个传递给该协程的应用程序实例中。

我们还需要考虑当我们的 Web 应用程序关闭时会发生什么。我们希望在关闭时主动关闭和清理数据库连接；否则，我们可能会留下悬空连接，给我们的数据库带来不必要的压力。aiohttp 还提供了一个第二个信号处理程序：`on_cleanup`。在这个处理程序中的协程将在我们的应用程序关闭时运行，这为我们提供了一个关闭连接池的便捷位置。这就像 `on_startup` 处理程序一样，我们只需调用 `append` 并传入我们想要运行的协程。

将所有这些部分组合起来，我们可以创建一个 Web 应用程序，该应用程序创建一个连接池到我们的产品数据库。为了测试这一点，让我们创建一个获取我们数据库中所有品牌数据的端点。这将是一个名为 `/brands` 的 GET 端点。

列表 9.2 连接到产品数据库

```
import asyncpg
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from asyncpg import Record
from asyncpg.pool import Pool
from typing import List, Dict

routes = web.RouteTableDef()
DB_KEY = 'database'

async def create_database_pool(app: Application):          ❶
    print('Creating database pool.')
    pool: Pool = await asyncpg.create_pool(host='127.0.0.1',
                                           port=5432,
                                           user='postgres',
                                           password='password',
                                           database='products',
                                           min_size=6,
                                           max_size=6)
    app[DB_KEY] = pool

async def destroy_database_pool(app: Application):         ❷
    print('Destroying database pool.')
    pool: Pool = app[DB_KEY]
    await pool.close()

@routes.get('/brands')
async def brands(request: Request) -> Response:            ❸
    connection: Pool = request.app[DB_KEY]
    brand_query = 'SELECT brand_id, brand_name FROM brand'
    results: List[Record] = await connection.fetch(brand_query)
    result_as_dict: List[Dict] = [dict(brand) for brand in results]
    return web.json_response(result_as_dict)

app = web.Application()
app.on_startup.append(create_database_pool)                ❹
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app)
```

❶ 创建数据库池，并将其存储在应用程序实例中。

❷ 在应用程序实例中销毁池。

❸ 查询所有品牌并将结果返回给客户端。

❹ 将创建和销毁池的协程添加到启动和清理过程中。

我们首先定义两个协程来创建和销毁连接池。在`create_database_pool`中，我们创建一个池并将其存储在应用程序中的`DB_KEY`下。然后，在`destroy_database_pool`中，我们从应用程序实例中获取池并等待其关闭。当我们启动应用程序时，我们将这两个协程分别附加到`on_startup`和`on_cleanup`信号处理程序。

接下来，我们定义我们的品牌路由。我们首先从请求中获取数据库池并运行一个查询以获取我们数据库中的所有品牌。然后，我们遍历每个品牌，将它们转换为字典。这是因为 aiohttp 不知道如何序列化 asyncpg `Record` 实例。当运行此应用程序时，你应该能够在浏览器中访问`localhost:8080/brands`并看到数据库中显示的所有品牌作为 JSON 列表，如下所示：

```
[{"brand_id": 1, "brand_name": "his"}, {"brand_id": 2, "brand_name": "he"}, {"brand_id": 3, "brand_name": "at"}]
```

我们现在已经创建了我们的第一个 RESTful 集合 API 端点。接下来，让我们看看如何创建创建和更新单例资源的端点。我们将实现两个端点：一个用于通过特定 ID 检索产品的 GET 端点和一个用于创建新产品的 POST 端点。

让我们从产品的 GET 端点开始。此端点将接受一个整数 ID 参数，这意味着要获取 ID 为 1 的产品，我们将调用`/products/1`。我们如何创建一个包含参数的路由？aiohttp 允许我们通过将任何参数包裹在花括号中来参数化我们的路由，因此我们的产品路由将是`/products/{id}`。当我们这样参数化时，我们将在请求的`match_info`字典中看到一个条目。在这种情况下，用户传递给`id`参数的任何内容都将作为字符串在`request.match_info['id']`中可用。

由于我们可能传递一个无效的字符串作为 ID，因此我们需要添加一些错误处理。客户端也可能请求一个不存在的 ID，因此我们需要适当地处理“未找到”的情况。对于这些错误情况，我们将返回 HTTP 400 状态码以指示客户端发出了一个错误请求。对于产品不存在的情况，我们将返回 HTTP 404 状态码。为了表示这些错误情况，aiohttp 为每个 HTTP 状态码提供了一套异常。在错误情况下，我们可以直接抛出它们，客户端将接收到适当的状态码。

列表 9.3 获取特定产品

```
import asyncpg
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from asyncpg import Record
from asyncpg.pool import Pool

routes = web.RouteTableDef()
DB_KEY = 'database'

@routes.get('/products/{id}')
async def get_product(request: Request) -> Response:
    try:
        str_id = request.match_info['id']                               ❶
        product_id = int(str_id)

        query = \
            """
            SELECT
            product_id,
            product_name,
            brand_id
            FROM product
            WHERE product_id = $1
            """

        connection: Pool = request.app[DB_KEY]
        result: Record = await connection.fetchrow(query, product_id)   ❷

        if result is not None:                                          ❸
            return web.json_response(dict(result))
        else:
            raise web.HTTPNotFound()
    except ValueError:
        raise web.HTTPBadRequest()

async def create_database_pool(app: Application):
    print('Creating database pool.')
    pool: Pool = await asyncpg.create_pool(host='127.0.0.1',
                                           port=5432,
                                           user='postgres',
                                           password='password',
                                           database='products',
                                           min_size=6,
                                           max_size=6)
    app[DB_KEY] = pool

async def destroy_database_pool(app: Application):
    print('Destroying database pool.')
    pool: Pool = app[DB_KEY]
    await pool.close()

app = web.Application()
app.on_startup.append(create_database_pool)
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app)
```

❶ 从 URL 中获取`product_id`参数。

❷ 对单个产品运行查询。

❸ 如果我们有结果，将其转换为 JSON 并发送给客户端；否则，发送“404 not found。”

接下来，让我们看看如何创建一个用于在数据库中创建新产品的 POST 端点。我们将以 JSON 字符串的形式在请求体中发送我们想要的数据，然后将其转换为插入查询。在这里，我们需要进行一些错误检查以查看 JSON 是否有效，如果不是，则向客户端发送一个错误请求。

列表 9.4 创建产品端点

```
import asyncpg
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from chapter_09.listing_9_2 import create_database_pool, destroy_database_pool

routes = web.RouteTableDef()
DB_KEY = 'database'

@routes.post('/product')
async def create_product(request: Request) -> Response:
    PRODUCT_NAME = 'product_name'
    BRAND_ID = 'brand_id'

    if not request.can_read_body:
        raise web.HTTPBadRequest()

    body = await request.json()

    if PRODUCT_NAME in body and BRAND_ID in body:
        db = request.app[DB_KEY]
        await db.execute('''INSERT INTO product(product_id,
                                                product_name,
                                                brand_id)
                                                VALUES(DEFAULT, $1, $2)''',
                         body[PRODUCT_NAME],
                         int(body[BRAND_ID]))
        return web.Response(status=201)
    else:
        raise web.HTTPBadRequest()

app = web.Application()
app.on_startup.append(create_database_pool)
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app)
```

我们首先检查是否有体`request.can_read_body`，如果没有，我们快速返回一个错误响应。然后，我们使用`json`协程将请求体作为字典获取。为什么这是一个协程而不是一个普通方法？如果我们有一个特别大的请求体，结果可能会被缓冲，并且可能需要一些时间来读取。我们不是阻塞我们的处理器等待所有数据到来，而是`await`直到所有数据都到达。然后我们将记录插入产品表，并将 HTTP 201 创建状态返回给客户端。

使用 cURL，你应该能够执行以下操作将产品插入到你的数据库中，并得到 HTTP 201 响应。

```
curl -i -d '{"product_name":"product_name", "brand_id":1}' localhost:8080/product
HTTP/1.1 201 Created
Content-Length: 0
Content-Type: application/octet-stream
Date: Tue, 24 Nov 2020 13:27:44 GMT
Server: Python/3.9 aiohttp/3.6.2
```

虽然这里的错误处理应该更加健壮（如果品牌 ID 是一个字符串而不是整数或 JSON 格式不正确会发生什么？），但这说明了如何处理`postdata`以将记录插入我们的数据库。

### 9.1.4 比较 aiohttp 与 Flask

使用 aiohttp 和异步就绪的 Web 框架，我们可以使用如 asyncpg 之类的库。除了使用 asyncio 库之外，与类似同步框架（如 Flask）相比，使用 aiohttp 框架有什么好处？

虽然它高度依赖于服务器配置、数据库硬件和其他因素，但基于 asyncio 的应用程序可以使用更少的资源实现更好的吞吐量。在同步框架中，每个请求处理器从开始到结束运行，不会中断。在异步框架中，当我们的`await`表达式挂起执行时，它们给框架一个处理其他工作的机会，从而提高效率。

为了测试这一点，让我们构建一个用于我们的品牌端点的 Flask 替代品。我们将假设对 Flask 和同步数据库驱动程序有基本的了解，尽管即使你不了解这些，你也应该能够理解代码。为了开始，我们将使用以下命令安装 Flask 和 psycopg2，一个同步的 Postgres 驱动程序：

```
pip install -Iv flask==2.0.1
pip install -Iv psycopg2==2.9.1
```

对于 psycopg，你可能会在安装时遇到编译错误。如果你遇到这种情况，你可能需要安装 Postgres 工具和 open SSL 或其他库。通过搜索你的错误，你应该能够找到答案。现在，让我们实现我们的端点。我们首先将创建到数据库的连接。然后，在我们的请求处理器中，我们将重用之前示例中的品牌查询，并将结果作为 JSON 数组返回。

列表 9.5 一个用于检索品牌的 Flask 应用程序

```
from flask import Flask, jsonify
import psycopg2

app = Flask(__name__)

conn_info = "dbname=products user=postgres password=password host=127.0.0.1"
db = psycopg2.connect(conn_info)

@app.route('/brands')
def brands():
    cur = db.cursor()
    cur.execute('SELECT brand_id, brand_name FROM brand')
    rows = cur.fetchall()
    cur.close()
    return jsonify([{'brand_id': row[0], 'brand_name': row[1]} for row in rows])
```

现在，我们需要运行我们的应用程序。Flask 自带一个开发服务器，但它不是生产就绪的，并且不会是一个公平的比较，特别是因为它只会运行一个进程，这意味着我们一次只能处理一个请求。我们需要使用一个生产 WSGI 服务器来测试这一点。我们将使用 Gunicorn 作为此示例，尽管你可以选择很多其他选项。让我们首先使用以下命令安装 Gunicorn：

```
pip install -Iv gunicorn==20.1.0
```

我们将在一个 8 核的机器上进行测试，所以我们将使用 Gunicorn 启动八个工作进程。运行 `gunicorn` `-w` `8` `chapter_09.listing_9_5:app`，你应该会看到八个工作进程启动：

```
[2020-11-24 09:53:39 -0500] [16454] [INFO] Starting gunicorn 20.0.4
[2020-11-24 09:53:39 -0500] [16454] [INFO] Listening at: http:/ /127.0.0.1:8000 (16454)
[2020-11-24 09:53:39 -0500] [16454] [INFO] Using worker: sync
[2020-11-24 09:53:39 -0500] [16458] [INFO] Booting worker with pid: 16458
[2020-11-24 09:53:39 -0500] [16459] [INFO] Booting worker with pid: 16459
[2020-11-24 09:53:39 -0500] [16460] [INFO] Booting worker with pid: 16460
[2020-11-24 09:53:39 -0500] [16461] [INFO] Booting worker with pid: 16461
[2020-11-24 09:53:40 -0500] [16463] [INFO] Booting worker with pid: 16463
[2020-11-24 09:53:40 -0500] [16464] [INFO] Booting worker with pid: 16464
[2020-11-24 09:53:40 -0500] [16465] [INFO] Booting worker with pid: 16465
[2020-11-24 09:53:40 -0500] [16468] [INFO] Booting worker with pid: 16468
```

这意味着我们已经为我们数据库创建了八个连接，并且可以并发处理八个请求。现在，我们需要一个工具来基准测试 Flask 和 aiohttp 的性能。命令行负载测试器适用于快速测试。虽然这不会是最准确的结果，但它会给我们一个性能的方向性想法。我们将使用一个名为 wrk 的负载测试器，尽管任何负载测试器，如 Apache Bench 或 Hey，都可以工作。你可以在 [`github.com/wg/wrk.`](https://github.com/wg/wrk) 上查看 wrk 的安装说明。

让我们先对我们的 Flask 服务器运行一个 30 秒的负载测试。我们将使用一个线程和 200 个连接，模拟 200 个并发用户尽可能快地击打我们的应用。在一个 8 核 2.4 GHz 的机器上，你可能会看到以下类似的结果：

```
Running 30s test @ http:/ /localhost:8000/brands
  1 threads and 200 connections
  16534 requests in 30.02s, 61.32MB read
  Socket errors: connect 0, read 1533, write 276, timeout 0
Requests/sec:    550.82
Transfer/sec:    2.04MB
```

我们每秒处理了大约 550 个请求——这不是一个坏的结果。让我们用 aiohttp 重新运行相同的测试并比较结果：

```
Running 30s test @ http:/ /localhost:8080/brands
  1 threads and 200 connections
  46774 requests in 30.01s, 191.45MB read
Requests/sec:   1558.46
Transfer/sec:   6.38MB
```

使用 aiohttp，我们能够每秒处理超过 1,500 个请求，这大约是我们使用 Flask 能做到的三倍。更重要的是，我们只使用了一个进程，而 Flask 需要总共 *八个进程* 来处理 *三分之一的请求*！你还可以通过在 aiohttp 前面放置 NGINX 并启动更多工作进程来进一步提高 aiohttp 的性能。

我们现在已经了解了如何使用 aiohttp 来构建数据库支持的 Web 应用程序的基础。在 Web 应用程序的世界里，aiohttp 与大多数不同之处在于它本身就是一个 Web 服务器，并且它不遵循 WSGI，可以独立运行。正如我们通过 Flask 看到的，这种情况并不常见。接下来，让我们了解 ASGI 的工作原理，并看看如何使用一个名为 Starlette 的 ASGI 兼容框架。

## 9.2 异步服务器网关接口

在上一个示例中，我们使用 Flask 时，使用了 Gunicorn WSGI 服务器来提供服务。WSGI 是将网络请求转发到网络框架（如 Flask 或 Django）的一种标准化方式。虽然有许多 WSGI 服务器，但它们并不是为了支持异步工作负载而设计的，因为 WSGI 规范的出现时间远早于 asyncio。随着异步网络应用的日益普及，一种从框架中抽象出其服务器的方法变得必要。因此，创建了 *异步服务器网关接口*，或称 ASGI。ASGI 是互联网空间中的相对新来者，但已经有一些流行的实现和框架支持它，包括 Django。

### 9.2.1 ASGI 与 WSGI 的比较如何？

WSGI 是从破碎的 Web 应用框架景观中诞生的。在 WSGI 之前，选择一个框架可能会限制可用的 Web 服务器接口类型，因为两者之间没有标准化的接口。WSGI 通过为 Web 服务器提供与 Python 框架通信的简单 API 来解决这个问题。WSGI 在 2004 年随着 PEP-333（Python 增强提案；[`www.python.org/dev/peps/pep-0333/`](https://www.python.org/dev/peps/pep-0333/)) 的接受正式进入 Python 生态系统，现在已成为 Web 应用部署的事实标准。

然而，当涉及到异步工作负载时，WSGI 就不再适用了。WSGI 规范的核心是一个简单的 Python 函数。例如，让我们看看我们可以构建的最简单的 WSGI 应用。

列表 9.6 一个 WSGI 应用

```
def application(env, start_response):
    start_response('200 OK', [('Content-Type','text/html')])
    return [b"WSGI hello!"]
```

我们可以通过运行 `gunicorn` `chapter_09.listing_ 9_6` 来运行此应用，并用 `curl` `http:/ /127.0.0.1:8000` 进行测试。如您所见，我们没有地方可以使用 `await`。此外，WSGI 只支持响应/请求生命周期，这意味着它不适用于长连接协议，如 WebSockets。ASGI 通过重新设计 API 以使用协程来解决这个问题。让我们将我们的 WSGI 示例转换为 ASGI。

列表 9.7 一个简单的 ASGI 应用

```
async def application(scope, receive, send):
    await send({
        'type': 'http.response.start',
        'status': 200,
        'headers': [[b'content-type', b'text/html']]
    })
    await send({'type': 'http.response.body', 'body': b'ASGI hello!'})
```

ASGI 应用函数有三个参数：一个作用域字典、一个接收协程和一个发送协程，这允许我们分别发送和接收数据。在我们的例子中，我们发送 HTTP 响应的开始，然后是主体。

现在，我们该如何提供上述应用呢？有几种 ASGI 的实现方式，但我们将使用一个流行的名为 Uvicorn ([`www.uvicorn.org/`](https://www.uvicorn.org/)) 的工具。Uvicorn 是基于 uvloop 和 httptools 构建的，它们是 asyncio 事件循环的快速 C 实现（我们实际上并不依赖于 asyncio 提供的事件循环，我们将在第十四章中了解更多）以及 HTTP 解析。我们可以通过运行以下命令来安装 Uvicorn：

```
pip install -Iv uvicorn==0.14.0
```

现在，我们可以使用以下命令运行我们的应用：

```
uvicorn chapter_09.listing_9_7:application
```

如果我们访问 http:/ /localhost:8000，我们应该能看到我们的“hello”消息被打印出来。虽然我们在这里直接使用 Uvicorn 来测试，但更好的做法是使用 Gunicorn 与 Uvicorn 结合，因为 Gunicorn 将具有在崩溃时重启工作进程的逻辑。我们将在第 9.4 节中看到如何使用 Django 来实现这一点。

我们应该记住，虽然 WSGI 是一个被接受的 PEP，但 ASGI 还没有被接受，并且截至本文撰写时，它仍然相对较新。预计 ASGI 的工作原理的细节会随着 asyncio 生态系统的变化而发展和变化。

现在，我们已经了解了 ASGI 的基础知识以及它与 WSGI 的比较。虽然我们学到的内容非常底层，但我们还是希望有一个框架来帮我们处理 ASGI！有几个符合 ASGI 规范的框架，让我们来看一个流行的例子。

## 9.3 使用 Starlette 的 ASGI

Starlette 是由 Uvicorn 和其他流行库（如 Django REST 框架）的创建者 Encode 创建的一个小型 ASGI 兼容框架。它提供了相当令人印象深刻的性能（在撰写本文时），WebSocket 支持以及更多。您可以在[`www.starlette.io/`](https://www.starlette.io/)查看其文档。让我们看看如何使用它实现简单的 REST 和 WebSocket 端点。要开始，让我们首先使用以下命令安装它：

```
pip install -Iv starlette==0.15.0
```

### 9.3.1 使用 Starlette 的 REST 端点

让我们通过重新实现之前章节中的品牌端点来开始学习 Starlette。我们将通过创建`Starlette`类的一个实例来创建我们的应用程序。这个类有几个我们感兴趣的参数：一个`route`对象列表和一个在启动和关闭时运行的协程列表。`Route`对象是将字符串路径（在我们的例子中是品牌）映射到协程或另一个可调用对象的映射。与 aiohttp 类似，这些协程有一个表示请求的参数，并返回一个响应，所以我们的路由处理程序将非常类似于我们的 aiohttp 版本。略有不同的是我们处理共享数据库池的方式。我们仍然在我们的 Starlette 应用程序实例中存储它，但它位于一个状态对象内部。

列表 9.8 Starlette 品牌端点

```
import asyncpg
from asyncpg import Record
from asyncpg.pool import Pool
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from typing import List, Dict

async def create_database_pool():
    pool: Pool = await asyncpg.create_pool(host='127.0.0.1',
                                           port=5432,
                                           user='postgres',
                                           password='password',
                                           database='products',
                                           min_size=6,
                                           max_size=6)
    app.state.DB = pool

async def destroy_database_pool():
    pool = app.state.DB
    await pool.close()

async def brands(request: Request) -> Response:
    connection: Pool = request.app.state.DB
    brand_query = 'SELECT brand_id, brand_name FROM brand'
    results: List[Record] = await connection.fetch(brand_query)
    result_as_dict: List[Dict] = [dict(brand) for brand in results]
    return JSONResponse(result_as_dict)

app = Starlette(routes=[Route('/brands', brands)],
                on_startup=[create_database_pool],
                on_shutdown=[destroy_database_pool])
```

现在我们有了品牌端点，让我们使用 Uvicorn 来启动它。我们将启动八个工作进程，就像之前一样，使用以下命令：

```
uvicorn --workers 8 --log-level error chapter_09.listing_9_8:app
```

你应该能够在`localhost:8000/brands`这个端点上访问，并看到品牌表的内容，就像之前一样。现在我们的应用程序正在运行，让我们快速进行基准测试，看看它与 aiohttp 和 Flask 相比如何。我们将使用之前相同的 wrk 命令，200 个连接，持续 30 秒：

```
Running 30s test @ http:/ /localhost:8000/brands
  1 threads and 200 connections
Requests/sec:   4365.37
Transfer/sec:   16.07MB
```

我们每秒处理了超过 4,000 个请求，远远超过了 Flask 和 aiohttp！因为我们之前只运行了一个 aiohttp 工作进程，所以这并不是一个完全公平的比较（在 NGINX 后面有八个 aiohttp 工作进程时，我们会得到类似的数据），但这显示了异步框架提供的吞吐量能力。

### 9.3.2 使用 Starlette 的 WebSocket

在传统的 HTTP 请求中，客户端向服务器发送请求，服务器返回一个响应，这就是事务的结束。如果我们想构建一个用户无需刷新就能更新的网页呢？例如，我们可能有一个实时计数器，显示当前有多少用户在网站上。我们可以通过 HTTP 和一些 JavaScript 来实现这一点，JavaScript 会轮询一个端点，告诉我们网站上有多少用户。我们可以每隔几秒就访问一次端点，用最新的结果更新页面。

虽然这可以工作，但它有一些缺点。主要的缺点是我们给我们的 Web 服务器增加了额外的负载，每个请求和响应周期都会消耗时间和资源。这尤其令人反感，因为我们的用户数可能在请求之间没有变化，导致系统在没有新信息的情况下承受压力（我们可以通过缓存来缓解这个问题，但这个观点仍然成立，而且缓存引入了其他复杂性和开销）。HTTP 轮询在数字上等同于一个坐在车后座的孩子反复问，“我们到了吗？”

WebSocket 提供了 HTTP 轮询的替代方案。与 HTTP 的请求/响应周期不同，我们建立一个持久的套接字。然后，我们只需在这个套接字上自由发送数据。这个套接字是双向的，这意味着我们可以在不通过 HTTP 请求生命周期的情况下，向服务器发送数据并从服务器接收数据。要将此应用于显示最新用户数的示例，一旦我们连接到 WebSocket，服务器就可以直接“告诉我们”是否有新的用户数。如图 9.1 所示，我们不需要反复询问，这会创建额外的负载，并可能接收到不是新的数据。

![09-01](img/09-01.png)

图 9.1 与 WebSocket 相比，HTTP 轮询检索数据

Starlette 提供了一个易于理解的接口来支持 WebSocket。为了看到这个功能在行动中的样子，我们将构建一个简单的 WebSocket 端点，它会告诉我们有多少用户同时连接到 WebSocket 端点。要开始，我们首先需要安装 WebSocket 支持：

```
pip install -Iv websockets==9.1
```

接下来，我们需要实现我们的 WebSocket 端点。我们的计划是保持一个内存中所有已连接客户端 WebSocket 的列表。当新的客户端连接时，我们将它们添加到列表中，并将新用户数发送给列表中的所有客户端。当客户端断开连接时，我们将它们从列表中移除，并更新其他客户端关于用户数变化的信息。我们还将添加一些基本的错误处理。如果发送这些消息之一导致异常，我们将从列表中移除客户端。

在 Starlette 中，我们可以通过继承 `WebSocketEndpoint` 来创建一个端点来处理 WebSocket 连接。这个类有几个协程我们需要实现。第一个是 `on_connect`，当客户端连接到我们的套接字时会被触发。在 `on_connect` 中，我们将客户端的 WebSocket 存储在一个列表中，并将列表的长度发送给所有其他套接字。第二个协程是 `on_receive`；当客户端连接向服务器发送消息时会被触发。在我们的案例中，我们不需要实现这个，因为我们不期望客户端向我们发送任何数据。最后一个协程是 `on_disconnect`，当客户端断开连接时运行。在这种情况下，我们将客户端从已连接 WebSocket 列表中移除，并更新其他已连接客户端的最新用户数。

列表 9.9 Starlette WebSocket 端点

```
import asyncio
from starlette.applications import Starlette
from starlette.endpoints import WebSocketEndpoint
from starlette.routing import WebSocketRoute

class UserCounter(WebSocketEndpoint):
    encoding = 'text'
    sockets = []

    async def on_connect(self, websocket):                  ❶
        await websocket.accept()
        UserCounter.sockets.append(websocket)
        await self._send_count()

    async def on_disconnect(self, websocket, close_code):   ❷
        UserCounter.sockets.remove(websocket)
        await self._send_count()

    async def on_receive(self, websocket, data):
        pass

    async def _send_count(self):                            ❸
        if len(UserCounter.sockets) > 0:
            count_str = str(len(UserCounter.sockets))
            task_to_socket = {asyncio.create_task(websocket.send_text(count_str)): websocket
                              for websocket
                              in UserCounter.sockets}

            done, pending = await asyncio.wait(task_to_socket)

            for task in done:
                if task.exception() is not None:
                    if task_to_socket[task] in UserCounter.sockets:
                        UserCounter.sockets.remove(task_to_socket[task])

app = Starlette(routes=[WebSocketRoute('/counter', UserCounter)])
```

❶ 当客户端连接时，将其添加到套接字列表中，并通知其他用户新的计数。

❷ 当客户端断开连接时，将其从套接字列表中删除，并通知其他用户新的计数。

❸ 通知其他用户有多少用户已连接。如果在发送过程中发生异常，请将其从列表中删除。

现在，我们需要定义一个页面来与我们的 WebSocket 交互。我们将创建一个基本的脚本来连接到我们的 WebSocket 端点。当我们收到消息时，我们将使用最新的值更新页面上的计数器。

列表 9.10 使用 WebSocket 端点

```
<!DOCTYPE html>
<html lang="">
<head>
    <title>Starlette Web Sockets</title>
    <script>
        document.addEventListener("DOMContentLoaded", () => {
            let socket = new WebSocket("ws:/ /localhost:8000/counter");

            socket.onmessage = (event) => {
                const counter = document.querySelector("#counter");
                counter.textContent = event.data;
            };
        });
    </script>
</head>
<body>
    <span>Users online: </span>
    <span id="counter"></span>
</body>
</html>
```

在前面的列表中，脚本是最主要的工作部分。我们首先连接到我们的端点，然后定义一个 `onmessage` 回调。当服务器发送数据给我们时，这个回调就会运行。在这个回调中，我们从 DOM 中获取一个特殊元素并将其内容设置为接收到的数据。请注意，在我们的脚本中，我们不会在 `DOMContentLoaded` 事件之后执行此代码，如果没有这个事件，我们的计数器元素可能在脚本执行时不存在。

如果你使用 `uvicorn` `—workers` `1` `chapter_09.listing_9_9:app` 启动服务器并打开网页，你应该在页面上看到 `1`。如果你在单独的标签页中多次打开页面，你应该看到计数在所有标签页上增加。当你关闭一个标签页时，你应该看到所有其他打开标签页的计数减少。请注意，我们在这里只使用一个工作进程，因为我们共享内存中的状态（套接字列表）；如果我们使用多个工作进程，每个工作进程将有自己的 `socket` 列表。为了正确部署，你需要一些持久存储，例如数据库。

我们现在可以使用 aiohttp 和 Starlette 创建基于 asyncio 的 Web 应用程序，用于 REST 和 WebSocket 端点。虽然这些框架很受欢迎，但它们的受欢迎程度并不接近 Django，这个 Python Web 框架中的“千磅巨兽”。

## 9.4 Django 异步视图

Django 是最受欢迎和广泛使用的 Python 框架之一。它自带丰富的功能，从处理数据库的 ORM（对象关系映射器）到可定制的管理控制台。直到 3.0 版本，Django 应用程序仅支持作为 WSGI 应用程序部署，并且除了 `channels` 库之外对 asyncio 的支持很少。3.0 版本引入了对 ASGI 的支持，并开始了使 Django 完全异步的过程。最近，3.1 版本增加了对异步视图的支持，允许你直接在你的 Django 视图中使用 asyncio 库。在撰写本文时，Django 的异步支持尚属新功能，整体功能集仍然有所欠缺（例如，ORM 完全是同步的，但支持异步是未来的发展方向）。预计随着 Django 对异步的感知能力增强，这种支持将会增长和演变。

让我们通过构建一个小型应用程序来学习如何使用异步视图，该应用程序在视图中使用 aiohttp。想象一下，我们正在与外部 REST API 集成，并希望构建一个工具来并发运行几个请求，以查看响应时间、正文长度以及失败（异常）的数量。我们将构建一个视图，该视图接受 URL 和请求计数作为查询参数，调用该 URL 并汇总结果，以表格格式返回。

让我们开始确保我们安装了适当的 Django 版本：

```
pip install -Iv django==3.2.8
```

现在，让我们使用 Django 管理工具来创建我们应用程序的框架。我们将我们的项目命名为 `async_views`：

```
django-admin startproject async_views
```

一旦运行此命令，你应该会看到一个名为 `async_views` 的目录被创建，其结构如下：

```
async_views/
    manage.py
    async_views/
        __init__.py
        settings.py
        urls.py
        asgi.py
        wsgi.py
```

注意，我们既有 `wsgi.py` 文件也有 `asgi.py` 文件，这表明我们可以部署到这两种类型的网关接口。你现在应该能够使用 Uvicorn 来提供基本的 Django 欢迎页面。从顶级 `async_views` 目录运行以下命令：

```
gunicorn async_views.asgi:application -k uvicorn.workers.UvicornWorker
```

然后，当你访问 `localhost:8000` 时，你应该能看到 Django 欢迎页面（图 9.2）。

![09-02](img/09-02.png)

图 9.2 Django 欢迎页面

接下来，我们需要创建我们的应用程序，我们将称之为 `async_api`。在 `async_ views` 目录中，运行 `python manage.py startapp async_api`。这将为 `async_api` 应用程序构建 `model`、`view` 和其他文件。

现在，我们已经拥有了创建第一个异步视图所需的一切。在 `async_api` 目录中应该有一个 `views.py` 文件。在这个文件中，我们可以通过简单地将其声明为协程来指定一个异步视图。在这个文件中，我们将添加一个异步视图来并发地发出 HTTP 请求，并在 HTML 表格中显示它们的状态码和其他数据。

列表 9.11 Django 异步视图

```
import asyncio
from datetime import datetime
from aiohttp import ClientSession
from django.shortcuts import render
import aiohttp

async def get_url_details(session: ClientSession, url: str):
    start_time = datetime.now()
    response = await session.get(url)
    response_body = await response.text()
    end_time = datetime.now()
    return {'status': response.status,
            'time': (end_time - start_time).microseconds,
            'body_length': len(response_body)}

async def make_requests(url: str, request_num: int):
    async with aiohttp.ClientSession() as session:
        requests = [get_url_details(session, url) for _ in range(request_num)]
        results = await asyncio.gather(*requests, return_exceptions=True)
        failed_results = [str(result) for result in results if isinstance(result, Exception)]
        successful_results = [result for result in results if not isinstance(result, Exception)]
        return {'failed_results': failed_results, 'successful_results': successful_results}

async def requests_view(request):
    url: str = request.GET['url']
    request_num: int = int(request.GET['request_num'])
    context = await make_requests(url, request_num)
    return render(request, 'async_api/requests.html', context)
```

在前面的列表中，我们首先创建了一个用于发出请求并返回响应状态、请求总时间和响应正文长度的字典的协程。接下来，我们定义了一个名为 `requests_view` 的异步视图协程。这个视图从查询参数中获取 URL 和请求计数，然后使用 `gather` 并发地通过 `get_url_details` 发出请求。最后，我们从任何失败中过滤出成功的响应，并将结果放入上下文字典中，然后将其传递给 `render` 来构建响应。请注意，我们还没有构建响应的模板，现在只传递 `async_views/requests.html`。接下来，让我们构建模板，以便我们可以查看结果。

首先，我们需要在 `async_api` 目录下创建一个 `templates` 目录，然后在模板目录中我们需要创建一个 `async_api` 文件夹。一旦我们有了这个目录结构，我们就可以在 `async_api/templates/async_api` 中添加一个视图。我们将这个视图命名为 `requests.html`，并遍历来自我们视图的上下文字典，以表格格式放置结果。

列表 9.12 请求视图

```
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>Request Summary</title>
</head>
<body>
<h1>Summary of requests:</h1>
<h2>Failures:</h2>
<table>
    {% for failure in failed_results %}
    <tr>
        <td>{{failure}}</td>
    </tr>
    {% endfor %}
</table>
<h2>Successful Results:</h2>
<table>
    <tr>
        <td>Status code</td>
        <td>Response time (microseconds)</td>
        <td>Response size</td>
    </tr>
    {% for result in successful_results %}
    <tr>
        <td>{{result.status}}</td>
        <td>{{result.time}}</td>
        <td>{{result.body_length}}</td>
    </tr>
    {% endfor %}
</table>
</body>
</html>
```

在我们的视图中，我们创建了两个表格：一个用于显示我们遇到的任何异常，另一个用于显示我们能够成功获取的结果。虽然这不会是创建过的最漂亮的网页，但它将包含我们想要的所有相关信息。

接下来，我们需要将我们的模板和视图连接到一个 URL，这样它就会在我们用浏览器访问它时运行。在`async_api`文件夹中，创建一个`url.py`文件，内容如下：

列表 9.13 `async_api/url.py`文件

```
from django.urls import path
from . import views

app_name = 'async_api'

urlpatterns = [
    path('', views.requests_view, name='requests'),
]
```

现在，我们需要在我们的 Django 应用中包含`async_api`应用的 URL。在`async_views/async_views`目录中，你应该已经有一个`urls.py`文件。在这个文件中，你需要修改`urlpatterns`列表以引用`async_api`，完成之后它应该看起来像下面这样：

```
from django.contrib import admin
from django.urls import path, include
urlpatterns = [
    path('admin/', admin.site.urls),
    path('requests/', include('async_api.urls'))
]
```

最后，我们需要将`async_views`应用添加到已安装的应用中。在`async_views/async_views/settings.py`中，修改`INSTALLED_APPS`列表以包含`async_api`；完成之后它应该看起来像这样：

```
INSTALLED_APPS = [
    'django.contrib.admin',
    'django.contrib.auth',
    'django.contrib.contenttypes',
    'django.contrib.sessions',
    'django.contrib.messages',
    'django.contrib.staticfiles',
    'async_api'
]
```

现在，我们终于有了运行应用程序所需的一切。你可以使用我们首次创建 Django 应用时使用的相同`gunicorn`命令来启动应用程序。现在，你可以访问我们的端点并发出请求。例如，要并发访问 example.com 10 次并获取结果，请访问：

```
http:/ /localhost:8000/requests/?url=http:/ / example .com&request_num=10
```

虽然在您的机器上数字可能会有所不同，但你应该会看到一个像图 9.3 所示的页面。

![09-03](img/09-03.png)

图 9.3 请求异步视图

我们现在已经构建了一个 Django 视图，可以通过 ASGI 托管来并发地发出任意数量的 HTTP 请求，但如果你的情况是 ASGI 不可用呢？也许你正在使用一个依赖于它的旧应用；你还能托管异步视图吗？我们可以通过以下命令在 Gunicorn 下运行我们的应用程序来尝试这一点，使用`wsgi.py`中的 WSGI 应用和同步工作进程：

```
gunicorn async_views.wsgi:application
```

你仍然应该能够访问请求端点，并且一切都会正常工作。那么这是怎么工作的呢？当我们以 WSGI 应用运行时，每次我们访问一个异步视图，都会创建一个新的事件循环。我们可以通过在我们的视图中添加几行代码来证明这一点：

```
loop = asyncio.get_running_loop()
print(id(loop))
```

`id`函数将返回一个整数，该整数在整个对象的生命周期内保证是唯一的。当作为 WSGI 应用运行时，每次你访问请求端点，它都会打印一个不同的整数，这表明我们基于每个请求创建了一个新的事件循环。当以 ASGI 应用运行时保持相同的代码，你将看到每次都会打印相同的整数，因为 ASGI 将为整个应用程序只有一个事件循环。

这意味着我们可以在作为 WSGI 应用运行时获得异步视图和并发运行的好处。然而，除非你以 ASGI 应用的形式部署，否则任何需要事件循环跨多个请求运行的东西都不会工作。

### 9.4.1 在异步视图中运行阻塞工作

那么，在异步视图中进行阻塞工作会怎样呢？我们仍然处于许多库都是同步的世界，但这与单线程并发模型不兼容。ASGI 规范有一个函数可以处理这些情况，名为`sync_to_async`。

在第七章中，我们了解到我们可以在线程池执行器中运行同步 API，并获取可以使用 asyncio 的 awaitables。`sync_to_async`函数本质上就是这样做的，但有一些值得注意的注意事项。

第一个注意事项是`sync_to_async`有一个线程敏感性的概念。在许多情况下，具有共享状态的同步 API 并没有设计成可以从多个线程中调用，这样做可能会导致竞态条件。为了处理这个问题，`sync_to_async`默认为“线程敏感”模式（具体来说，这个函数有一个默认为`True`的`thread_sensitive`标志）。这意味着我们传递给 Django 的任何同步代码都会在 Django 的主线程中运行。这意味着我们在这里所做的任何阻塞操作都会阻塞整个 Django 应用程序（如果我们正在运行多个 WSGI/ASGI 工作进程，至少会阻塞一个），通过这种方式，我们通过这样做而失去了异步堆栈的一些好处。

如果我们处于线程敏感性不是问题的情况（换句话说，当没有共享状态，或者共享状态不依赖于在特定线程中时），我们可以将`thread_sensitive`更改为`False`。这将使每个调用都在新线程中运行，给我们一个不会阻塞 Django 主线程的东西，并保留异步堆栈的更多好处。

为了看到这个功能在实际中的应用，让我们创建一个新的视图来测试`sync_to_async`的不同变体。我们将创建一个使用`time.sleep`使线程休眠的函数，并将其传递给`sync_to_async`。我们将向我们的端点添加一个查询参数，这样我们就可以轻松地在线程敏感性模式之间切换，以查看其影响。首先，将以下定义添加到`async_views/async_api/views.py`中：

列表 9.14 sync_to_async 视图

```
from functools import partial
from django.http import HttpResponse
from asgiref.sync import sync_to_async

def sleep(seconds: int):
    import time
    time.sleep(seconds)

async def sync_to_async_view(request):
    sleep_time: int = int(request.GET['sleep_time'])
    num_calls: int = int(request.GET['num_calls'])
    thread_sensitive: bool = request.GET['thread_sensitive'] == 'True'
    function = sync_to_async(partial(sleep, sleep_time), thread_sensitive=thread_sensitive)
    await asyncio.gather(*[function() for _ in range(num_calls)])
    return HttpResponse('')
```

接下来，将以下内容添加到`async_views/async_api/urls.py`中的`urlpatterns`列表中，以连接视图：

```
path('sync_to_async', views.sync_to_async_view)
```

现在，你将能够访问端点。为了测试这一点，让我们在线程不敏感模式下使用以下 URL 连续睡眠 5 秒钟五次：

```
http:/ /127.0.0.1:8000/requests/sync_to_async?sleep_time=5&num_calls=5&thread_sensitive=False
```

你会注意到，由于我们正在运行多个线程，这个过程只需要 5 秒就能完成。如果你多次点击这个 URL，你也会注意到每次请求仍然只需要 5 秒，这表明请求之间并没有互相阻塞。现在，让我们将 `thread_sensitive` `url` 参数更改为 `True`，你将看到相当不同的行为。首先，视图将需要 25 秒才能返回，因为它正在依次进行五个 5 秒的调用。其次，如果你多次点击 URL，每个请求都会阻塞，直到另一个请求完成，因为我们正在阻塞 Django 的主线程。`sync_to_async` 函数为我们提供了几个选项，让我们可以使用现有的代码与异步视图一起使用，但你需要意识到你正在运行的线程敏感性，以及这可能会对异步性能带来的限制。

### 9.4.2 在同步视图中使用异步代码

下一个合乎逻辑的问题是，“如果我有一个同步视图，但我想使用 asyncio 库怎么办？” ASGI 规范还有一个名为 `async_to_sync` 的特殊函数。这个函数接受一个协程并在事件循环中运行它，以同步方式返回结果。如果没有事件循环（如 WSGI 应用程序的情况），则会在每个请求上为我们创建一个新的事件循环；否则，它将在当前事件循环中运行（如我们作为 ASGI 应用程序运行时的情况）。为了尝试这个功能，让我们创建一个新的 `requests` 端点版本，作为一个同步视图，同时仍然使用我们的异步请求函数。

列表 9.15 在同步视图中调用异步代码

```
from asgiref.sync import async_to_sync

def requests_view_sync(request):
    url: str = request.GET['url']
    request_num: int = int(request.GET['request_num'])
    context = async_to_sync(partial(make_requests, url, request_num))()
    return render(request, 'async_api/requests.html', context)
```

接下来，将以下内容添加到 `urls.py` 中的 `urlpatterns` 列表中：

```
path('async_to_sync', views.requests_view_sync)
```

然后，你将能够点击以下 URL 并看到与我们第一次异步视图相同的结果：

```
http:/ /localhost:8000/requests/async_to_sync?url=http:/ / example.com&request_num=10
```

即使在同步 WSGI 世界中，`sync_to_async` 也让我们能够在不完全是异步的情况下获得异步堆栈的一些性能优势。

## 摘要

+   我们已经学会了如何使用 aiohttp 和 asyncpg 将基本的 RESTful API 连接到数据库。

+   我们已经学会了如何使用 Starlette 创建符合 ASGI 规范的 Web 应用程序。

+   我们已经学会了如何使用 Starlette 和 WebSockets 来构建无需 HTTP 轮询即可提供最新信息的 Web 应用程序。

+   我们已经学会了如何在 Django 中使用异步视图，并且也学习了如何在同步视图中使用异步代码，反之亦然。
