# 10 微服务

本章涵盖

+   微服务的基础

+   后端-for-前端模式

+   使用 asyncio 处理微服务通信

+   使用 asyncio 处理失败和重试

许多网络应用程序都是作为单体构建的。一个“单体”通常指一个中等或大型的应用程序，包含多个模块，这些模块作为单个单元独立部署和管理。虽然这种模型本身并没有什么错误（对于大多数网络应用程序来说，单体是完全可以接受的，甚至更受欢迎，因为它们通常更简单），但它确实有其缺点。

例如，如果你对一个单体应用程序进行小的修改，你需要部署整个应用程序，即使可能不受你修改影响的部分。例如，一个单体电子商务应用程序可能在一个应用程序中包含订单管理和产品列表端点，这意味着对产品端点的调整将需要重新部署订单管理代码。微服务架构可以帮助解决这些痛点。我们可以为订单和产品创建单独的服务，然后一个服务的更改不会影响另一个服务。

在本章中，我们将更深入地了解微服务和其背后的动机。我们将学习一种称为“后端-for-前端”的模式，并将其应用于电子商务微服务架构。然后我们将使用 aiohttp 和 asyncpg 实现此 API，学习如何利用并发来提高我们应用程序的性能。我们还将学习如何使用断路器模式正确处理失败和重试，以构建更健壮的应用程序。

## 10.1 为什么需要微服务？

首先，让我们定义一下什么是微服务。这是一个相当棘手的问题，因为没有标准化的定义，而且你可能会根据你问的人得到不同的答案。一般来说，“微服务”遵循一些指导原则：

+   它们是松散耦合且可独立部署的。

+   它们有自己的独立堆栈，包括数据模型。

+   它们通过 REST 或 gRPC 等协议进行通信。

+   它们遵循“单一职责”原则；也就是说，微服务应该“只做一件事，做好这件事。”

让我们将这些原则应用到电子商务店面这个具体的例子中。这样的应用程序有用户向我们的假设组织提供运输和支付信息，然后购买我们的产品。在单体架构中，我们会有一个应用程序和一个数据库来管理用户数据、账户数据（如他们的订单和运输信息）以及我们的可用产品。在微服务架构中，我们将有多个服务，每个服务都有自己的数据库来处理不同的关注点。我们可能有一个产品 API 和其自己的数据库，它只处理与产品相关的数据。我们可能有一个用户 API 和其自己的数据库，它处理用户账户信息，等等。

我们为什么选择这种架构风格而不是单体架构？对于大多数应用来说，单体架构是完全可以接受的；它们更容易管理。进行代码更改，并运行所有测试套件以确保看似微小的更改不会影响系统的其他区域。一旦运行了测试，你就可以作为一个单元部署应用程序。如果你的应用程序在负载下表现不佳？在这种情况下，你可以水平或垂直扩展，要么部署更多应用程序实例，要么部署到更强大的机器上以处理额外的用户。虽然管理单体架构在操作上更简单，但这种简单性有其缺点，这些缺点可能非常重要，具体取决于你想要做出哪些权衡。

### 10.1.1 代码的复杂性

随着应用的扩展和新增功能，其复杂性也在增长。数据模型可能会变得更加耦合，导致不可预见且难以理解的依赖关系。技术债务越来越大，使得开发速度变慢且更加复杂。虽然这对于任何增长中的系统都是真实的，但一个具有多个关注点的庞大代码库可能会加剧这种情况。

### 10.1.2 可扩展性

在单体架构中，如果你需要扩展，你需要添加你**整个**应用的更多实例，这可能导致技术成本效率低下。在电子商务应用的背景下，你通常会收到比仅仅浏览产品的用户少得多的订单。在单体架构中，为了扩展以处理更多查看产品的用户，你还需要扩展你的订单处理能力。在微服务架构中，你只需扩展产品服务，如果订单服务没有问题，则无需对其进行扩展。

### 10.1.3 团队和堆栈独立性

随着开发团队的壮大，新的挑战也随之出现。想象一下，你有五个团队在同一个单体代码库上工作，每个团队每天提交代码几次。合并冲突将成为一个日益严重的问题，每个人都需要处理，跨团队协调部署也是如此。使用独立且松耦合的微服务，这个问题就会小得多。如果一个团队拥有一个服务，他们可以独立地工作并部署它。这也允许团队在需要时使用不同的技术堆栈，一个服务可以是 Java，另一个是 Python。

### 10.1.4 asyncio 如何帮助？

微服务通常需要通过 REST 或 gRPC 等协议相互通信。由于我们可能同时与多个微服务进行通信，这打开了并发运行请求的可能性，从而创建了一种在同步应用中不会拥有的效率。

除了从异步堆栈中获得的资源效率优势之外，我们还获得了 asyncio API 的错误处理优势，例如`wait`和`gather`，这些 API 允许我们从一组协程或任务中聚合异常。如果某个特定组请求耗时过长或该组的一部分出现异常，我们可以优雅地处理它们。现在我们已经了解了微服务背后的基本动机，让我们学习一种常见的微服务架构模式，并看看如何实现它。

## 10.2 介绍后端-for-前端模式

当我们在微服务架构中构建 UI 时，我们通常需要从多个服务中获取数据以创建特定的 UI 视图。例如，如果我们正在构建用户订单历史 UI，我们可能需要从订单服务获取用户的订单历史，并将其与产品服务的产品数据合并。根据需求，我们可能还需要从其他服务获取数据。

这给我们的前端客户端带来了一些挑战。首先是用户体验问题。在独立服务中，我们的 UI 客户端将不得不通过互联网对每个服务进行一次调用。这会带来延迟和 UI 加载时间的问题。我们不能假设所有用户都有良好的互联网连接或快速的计算机；有些人可能在使用信号差的手机，有些人可能在使用较旧的计算机，还有些可能处于无法访问高速互联网的发展中国家。如果我们向五个服务发出五个缓慢的请求，可能会引起比发出一个缓慢请求更多的问题。

除了网络延迟的挑战之外，我们还有与良好的软件设计原则相关的挑战。想象一下，我们既有基于网络的 UI，也有 iOS 和 Android 移动 UI。如果我们直接调用每个服务并合并结果响应，我们需要在三个不同的客户端中复制执行此操作的逻辑，这既冗余又使我们面临客户端之间逻辑不一致的风险。

![10-01](img/10-01.png)

图 10.1 后端-for-前端模式

虽然有许多微服务设计模式，但其中一种可以帮助我们解决上述问题的是后端前端模式。在这个设计模式中，我们的 UI 不是直接与我们的服务通信，而是创建一个新的服务来执行这些调用并聚合响应。这解决了我们的问题，我们不再需要多次请求，而只需一次，从而减少了互联网上的往返次数。我们还可以在这个服务中嵌入任何与故障转移或重试相关的逻辑，从而节省我们的客户端重复相同逻辑的工作，并在我们需要更改逻辑时为我们提供一个更新逻辑的地方。这还使我们能够为不同类型的客户端提供多个后端前端服务。我们需要与之通信的服务可能需要根据我们是一个移动客户端还是基于 Web 的 UI 而有所不同。图 10.1 展示了这一点。现在我们理解了后端前端设计模式及其解决的问题，让我们将其应用于构建一个电子商务店面后端前端服务。

## 10.3 实现产品列表 API

让我们实现后端前端模式，为我们的电子商务店面桌面体验的“所有产品”页面。此页面显示我们网站上所有可用的产品，以及用户购物车和菜单栏中收藏项目的基本信息。为了增加销售额，当只有少量商品可用时，页面会有低库存警告。此页面顶部还有一个导航栏，包含有关用户收藏产品和购物车中数据的详细信息。图 10.2 展示了我们的 UI。

![10-02](img/10-02.png)

图 10.2 产品列表页面的原型

在一个包含多个独立服务的微服务架构中，我们需要从每个服务中请求适当的数据并将它们拼接起来以形成一个连贯的响应。让我们首先定义我们将需要的基服务和数据模型。

### 10.3.1 用户收藏服务

此服务跟踪用户到他们放入收藏夹的产品 ID 的映射。接下来，我们需要实现这些服务以支持我们的后端前端产品、库存、用户购物车和用户收藏。

用户购物车服务

这包含用户 ID 到他们放入购物车的产品 ID 的映射；数据模型与用户收藏服务相同。

库存服务

这包含了一个从产品 ID 到该产品可用库存的映射。

产品服务

这包含产品信息，如描述和 SKU。这与我们在第九章围绕我们的产品数据库实现的服务类似。

### 10.3.2 实现基服务

让我们从实现我们的库存服务的 aiohttp 应用程序开始，因为这将是我们最简单的服务。对于此服务，我们不会创建单独的数据模型；相反，我们只需返回 0 到 100 之间的随机数来模拟可用库存。我们还将添加随机延迟来模拟我们的服务间歇性缓慢，我们将使用此来演示如何在我们的产品列表服务中处理超时。出于开发目的，我们将此服务托管在端口 8001 上，以免干扰在第九章中运行的我们的产品服务，该服务在端口 8000 上运行。

列表 10.1 库存服务

```
import asyncio
import random
from aiohttp import web
from aiohttp.web_response import Response

routes = web.RouteTableDef()

@routes.get('/products/{id}/inventory')
async def get_inventory(request: Request) -> Response:
    delay: int = random.randint(0, 5)
    await asyncio.sleep(delay)
    inventory: int = random.randint(0, 100)
    return web.json_response({'inventory': inventory})

app = web.Application()
app.add_routes(routes)
web.run_app(app, port=8001)
```

接下来，让我们实现用户购物车和用户收藏服务。这两个服务的数据库模型是相同的，因此服务几乎相同，区别在于表名。让我们从这两个数据模型开始，即“用户购物车”和“用户收藏”。我们还将在这两个表中插入一些记录，以便我们有一些数据可以开始。首先，我们将从用户购物车表开始。

列表 10.2 用户购物车表

```
CREATE TABLE user_cart(
    user_id    INT NOT NULL,
    product_id INT NOT NULL
);

INSERT INTO user_cart VALUES (1, 1);
INSERT INTO user_cart VALUES (1, 2);
INSERT INTO user_cart VALUES (1, 3);
INSERT INTO user_cart VALUES (2, 1);
INSERT INTO user_cart VALUES (2, 2);
INSERT INTO user_cart VALUES (2, 5);
```

接下来，我们将创建用户收藏表并插入一些值；这将与之前的表非常相似。

列表 10.3 用户收藏表

```
CREATE TABLE user_favorite
(
    user_id    INT NOT NULL,
    product_id INT NOT NULL
);

INSERT INTO user_favorite VALUES (1, 1);
INSERT INTO user_favorite VALUES (1, 2);
INSERT INTO user_favorite VALUES (1, 3);
INSERT INTO user_favorite VALUES (3, 1);
INSERT INTO user_favorite VALUES (3, 2);
INSERT INTO user_favorite VALUES (3, 3);
```

为了模拟多个数据库，我们希望在每个 Postgres 数据库中创建这些表。回想一下第五章，我们可以使用 psql 命令行工具运行任意 SQL，这意味着我们可以使用以下两个命令为用户收藏和用户购物车创建两个数据库：

```
sudo -u postgres psql -c "CREATE DATABASE cart;"
sudo -u postgres psql -c "CREATE DATABASE favorites;"
```

由于我们现在需要设置和断开与多个不同数据库的连接，让我们在服务之间创建一些可重用的代码来创建 asyncpg 连接池。我们将在 aiohttp 的`on_startup`和`on_cleanup`钩子中重用它。

列表 10.4 创建和销毁数据库池

```
import asyncpg
from aiohttp.web_app import Application
from asyncpg.pool import Pool

DB_KEY = 'database'

async def create_database_pool(app: Application,
                               host: str,
                               port: int,
                               user: str,
                               database: str,
                               password: str):
    pool: Pool = await asyncpg.create_pool(host=host,
                                           port=port,
                                           user=user,
                                           password=password,
                                           database=database,
                                           min_size=6,
                                           max_size=6)
    app[DB_KEY] = pool

async def destroy_database_pool(app: Application):
    pool: Pool = app[DB_KEY]
    await pool.close()
```

上述列表应类似于我们在第五章中编写的用于设置数据库连接的代码。在`create_database_pool`中，我们创建一个连接池并将其放入我们的`Application`实例中。在`destroy_database_pool`中，我们从应用程序实例中获取连接池并将其关闭。

接下来，让我们创建服务。在 REST 术语中，收藏和购物车都是特定用户的子实体。这意味着每个端点的根将是用户，并将接受一个用户 ID 作为输入。例如，`/users/3/favorites`将获取用户`id`为`3`的收藏产品。首先，我们将创建用户收藏服务：

列表 10.5 用户收藏服务

```
import functools
from aiohttp import web
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from chapter_10.listing_10_4 import DB_KEY, create_database_pool, destroy_database_pool

routes = web.RouteTableDef()

@routes.get('/users/{id}/favorites')
async def favorites(request: Request) -> Response:
    try:
        str_id = request.match_info['id']
        user_id = int(str_id)
        db = request.app[DB_KEY]
        favorite_query = 'SELECT product_id from user_favorite where user_id = $1'
        result = await db.fetch(favorite_query, user_id)
        if result is not None:
            return web.json_response([dict(record) for record in result])
        else:
            raise web.HTTPNotFound()
    except ValueError:
        raise web.HTTPBadRequest()

app = web.Application()
app.on_startup.append(functools.partial(create_database_pool,
                                        host='127.0.0.1',
                                        port=5432,
                                        user='postgres',
                                        password='password',
                                        database='favorites'))
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app, port=8002)
```

接下来，我们将创建用户购物车服务。此代码将主要与我们的前一个服务相似，主要区别在于我们将与`user_cart`表交互。

列表 10.6 用户购物车服务

```
import functools
from aiohttp import web
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from chapter_10.listing_10_4 import DB_KEY, create_database_pool, destroy_database_pool

routes = web.RouteTableDef()

@routes.get('/users/{id}/cart')
async def time(request: Request) -> Response:
    try:
        str_id = request.match_info['id']
        user_id = int(str_id)
        db = request.app[DB_KEY]
        favorite_query = 'SELECT product_id from user_cart where user_id = $1'
        result = await db.fetch(favorite_query, user_id)
        if result is not None:
            return web.json_response([dict(record) for record in result])
        else:
            raise web.HTTPNotFound()
    except ValueError:
        raise web.HTTPBadRequest()

app = web.Application()
app.on_startup.append(functools.partial(create_database_pool,
                                        host='127.0.0.1',
                                        port=5432,
                                        user='postgres',
                                        password='password',
                                        database='cart'))
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app, port=8003)
```

最后，我们将实现产品服务。这将与我们在第九章中构建的 API 类似，不同之处在于我们将从数据库中获取所有产品而不是一个。通过以下列表，我们创建了四个服务来为我们的理论电子商务店面提供动力！

列表 10.7 产品服务

```
import functools
from aiohttp import web
from aiohttp.web_request import Request
from aiohttp.web_response import Response
from chapter_10.listing_10_4 import DB_KEY, create_database_pool, destroy_database_pool

routes = web.RouteTableDef()

@routes.get('/products')
async def products(request: Request) -> Response:
    db = request.app[DB_KEY]
    product_query = 'SELECT product_id, product_name FROM product'
    result = await db.fetch(product_query)
    return web.json_response([dict(record) for record in result])

app = web.Application()
app.on_startup.append(functools.partial(create_database_pool,
                                        host='127.0.0.1',
                                        port=5432,
                                        user='postgres',
                                        password='password',
                                        database='products'))
app.on_cleanup.append(destroy_database_pool)

app.add_routes(routes)
web.run_app(app, port=8000)
```

### 10.3.3 实现后端前端服务

接下来，让我们构建后端前端服务。我们首先从基于 UI 需求的一些 API 要求开始。产品加载时间对我们应用程序至关重要，因为我们的用户等待时间越长，他们继续浏览我们网站的可能性就越小，他们购买我们产品的可能性也就越小。这使得我们的要求集中在尽可能快地向用户提供最小可行数据：

+   API 不应该等待产品服务超过 1 秒。如果超过 1 秒，我们应该响应超时错误（HTTP 代码 504），这样 UI 就不会无限期地挂起。

+   用户购物车和收藏夹数据是可选的。如果我们能在 1 秒内获取到，那就太好了！如果不行，我们只需返回我们拥有的产品数据。

+   产品库存数据也是可选的。如果我们无法获取它，只需返回产品数据。

在这些要求的基础上，我们为自己提供了一些绕过缓慢服务或已崩溃服务或存在其他网络问题的方法。这使得我们的服务，以及因此使用它的用户界面，更加健壮。虽然它可能不会总是提供所有数据以提供完整的用户体验，但它有足够的数据来创建一个可用的体验。即使结果是产品服务的灾难性故障，我们也不会让用户无限期地挂起，使用忙碌的旋转器或其他糟糕的用户体验。

接下来，让我们定义我们希望我们的响应看起来像什么。导航栏只需要我们购物车和收藏夹中的项目数量，因此我们的响应将只表示这些为标量值。由于我们的购物车或收藏夹服务可能会超时或出现错误，我们将允许此值为`null`。对于我们的产品数据，我们只想在我们的正常产品数据中添加库存值，因此我们将添加此数据到产品数组中。这意味着我们的响应将类似于以下内容：

```
{
 "cart_items": 1,
 "favorite_items": null,
 "products": [{"product_id": 4, "inventory": 4},
              {"product_id": 3, "inventory": 65}]
}
```

在这种情况下，用户购物车中有一件商品。他们可能有收藏的商品，但结果为`null`，因为无法访问收藏夹服务。最后，我们有两种产品要显示，库存分别为 4 件和 65 件。

那么，我们应该如何开始实现这个功能呢？我们需要通过 HTTP 与我们的 REST 服务进行通信，因此 aiohttp 的网络客户端功能是这一点的自然选择，因为我们已经在使用框架的网络服务器。接下来，我们发送哪些请求，如何对它们进行分组和管理超时？首先，我们应该考虑我们可以并发运行的最大请求数。我们可以并发运行的请求数越多，理论上我们返回客户端响应的速度就越快。在我们的情况下，在我们获得产品 ID 之前，我们不能请求库存，因此我们不能并发运行，但我们的产品、购物车和收藏服务之间没有相互依赖。这意味着我们可以使用 `wait` 这样的 asyncio API 并发运行它们。使用 `wait` 并设置超时将给我们一个 `done` 集合，我们可以检查哪些请求因错误而完成，哪些在超时后仍在运行，这给了我们处理任何失败的机会。然后，一旦我们有了产品 ID 以及可能的用户收藏和购物车数据，我们就可以开始拼接我们的最终响应并将其发送回客户端。

我们将创建一个 `/products/all` 端点来完成此操作，该端点将返回这些数据。通常，我们希望在 URL、请求头或 cookie 中接受当前登录用户的 ID，以便我们可以在向我们的下游服务发出请求时使用它。在这个例子中，为了简单起见，我们将把这个 ID 硬编码到我们已经将数据插入我们数据库的用户身上。

列表 10.8 产品后端-前端

```
import asyncio
from asyncio import Task
import aiohttp
from aiohttp import web, ClientSession
from aiohttp.web_request import Request
from aiohttp.web_response import Response
import logging
from typing import Dict, Set, Awaitable, Optional, List

routes = web.RouteTableDef()

PRODUCT_BASE = 'http:/ /127.0.0.1:8000'
INVENTORY_BASE = 'http:/ /127.0.0.1:8001'
FAVORITE_BASE = 'http:/ /127.0.0.1:8002'
CART_BASE = 'http:/ /127.0.0.1:8003'

@routes.get('/products/all')
async def all_products(request: Request) -> Response:
    async with aiohttp.ClientSession() as session:
        products = asyncio.create_task(session.get(f'{PRODUCT_BASE}/products'))
        favorites = asyncio.create_task(session.get(f'{FAVORITE_BASE}/users/3/favorites'))
        cart = asyncio.create_task(session.get(f'{CART_BASE}/users/3/cart'))

        requests = [products, favorites, cart]
        done, pending = await asyncio.wait(requests, timeout=1.0)                     ❶

        if products in pending:                                                       ❷
            [request.cancel() for request in requests]
            return web.json_response({'error': 'Could not reach products service.'}, status=504)
        elif products in done and products.exception() is not None:
            [request.cancel() for request in requests]
            logging.exception('Server error reaching product service.', exc_info=products.exception())
            return web.json_response({'error': 'Server error reaching products service.'}, status=500)
        else:
            product_response = await products.result().json()                         ❸
            product_results: List[Dict] = await get_products_with_inventory(session, product_response)

            cart_item_count: Optional[int] = await get_response_item_count(cart,
                                                                           done,
                                                                           pending,
                                                                           'Error getting user cart.')
            favorite_item_count: Optional[int] = await get_response_item_count(favorites,
                                                                               done,
                                                                               pending,
                                                                               'Error getting user favorites.')
            return web.json_response({'cart_items': cart_item_count,
                                      'favorite_items': favorite_item_count,
                                      'products': product_results})

async def get_products_with_inventory(session: ClientSession,                         ❹
                      product_response) -> List[Dict]:                                ❹
    def get_inventory(session: ClientSession, product_id: str) -> Task:
        url = f"{INVENTORY_BASE}/products/{product_id}/inventory"
        return asyncio.create_task(session.get(url))

    def create_product_record(product_id: int, inventory: Optional[int]) -> Dict:
        return {'product_id': product_id, 'inventory': inventory}

    inventory_tasks_to_product_id = {
        get_inventory(session, product['product_id']): product['product_id'] for product in product_response
    }

    inventory_done, inventory_pending = await asyncio.wait(inventory_tasks_to_product_id.keys(), timeout=1.0)

    product_results = []

    for done_task in inventory_done:
        if done_task.exception() is None:
            product_id = inventory_tasks_to_product_id[done_task]
            inventory = await done_task.result().json()
            product_results.append(create_product_record(product_id, inventory['inventory']))
        else:
            product_id = inventory_tasks_to_product_id[done_task]
            product_results.append(create_product_record(product_id, None))
            logging.exception(f'Error getting inventory for id {product_id}',
                              exc_info=inventory_tasks_to_product_id[done_task].exception())

    for pending_task in inventory_pending:
        pending_task.cancel()
        product_id = inventory_tasks_to_product_id[pending_task]
        product_results.append(create_product_record(product_id, None))

    return product_results

async def get_response_item_count(task: Task,
                                  done: Set[Awaitable],
                                  pending: Set[Awaitable],
                                  error_msg: str) -> Optional[int]:                   ❺
    if task in done and task.exception() is None:
        return len(await task.result().json())
    elif task in pending:
        task.cancel()
    else:
        logging.exception(error_msg, exc_info=task.exception())
    return None

app = web.Application()
app.add_routes(routes)
web.run_app(app, port=9000)
```

❶ 创建任务以并发查询我们拥有的三个服务。

❷ 如果产品请求超时，则返回错误，因为我们无法继续。

❸ 从产品响应中提取数据，并使用它来获取库存数据。

❹ 给定一个产品响应，请求库存。

❺ 获取 JSON 数组响应中项目数量的便捷方法

在前面的列表中，我们首先定义了一个名为 `all_products` 的路由处理程序。在 `all_products` 中，我们并发地向我们的产品、购物车和收藏服务发送请求，并使用 `wait` 给这些请求 1 秒的时间来完成。一旦它们全部完成，或者我们等待了 1 秒，我们就开始处理结果。

由于产品响应至关重要，我们首先检查其状态。如果它仍然处于挂起状态或出现异常，我们将取消任何挂起的请求并向客户端返回错误。如果出现异常，我们将以 HTTP 500 错误响应，表示服务器问题。如果出现超时，我们将以 504 错误响应，表示我们无法访问服务。这种具体性为我们提供了关于他们是否应该再次尝试的线索，同时也为我们提供了更多有用的信息，这些信息可用于任何监控和调整（例如，我们可以设置专门用于监控 504 响应率的警报）。

如果我们从产品服务中获得成功的响应，我们现在可以开始处理它并请求库存编号。我们在一个名为 `get_products_with_inventory` 的辅助函数中做这项工作。在这个辅助函数中，我们从响应体中提取产品 ID，并使用这些 ID 向库存服务构造请求。由于我们的库存服务一次只接受一个产品 ID（理想情况下，你可能会将这些批量到一个请求中，但我们将假设管理库存服务的团队在这个方法上存在问题），我们将为每个产品创建一个请求库存的任务列表。我们将再次将这些任务传递给 `wait` 协程，给它们 1 秒钟的时间来完成。

由于库存编号是可选的，一旦我们的超时时间到达，我们就开始处理 `done` 和 `pending` 两个库存请求集中的所有内容。如果我们从库存服务获得成功的响应，我们将创建一个包含产品信息和库存编号的字典。如果有异常或请求仍在 `pending` 集中，我们将创建一个库存为 `None` 的记录，表示我们无法检索它。使用 `None` 将在我们将响应转换为 JSON 时给我们一个 `null` 值。

最后，我们检查购物车和收藏夹的响应。对于这两个请求，我们只需要计算返回的项目数量。由于这种逻辑对两个服务几乎是相同的，我们创建了一个名为 `get_response_item_count` 的辅助方法来计数。在 `get_response_item_count` 中，如果我们从购物车或收藏夹服务获得成功的响应，它将是一个 JSON 数组，因此我们计算并返回该数组中的项目数量。如果有异常或请求超过 1 秒，我们将结果设置为 `None`，这样我们就可以在我们的 JSON 响应中获得一个 `null` 值。

这种实现为我们提供了一种合理稳健的方式来处理非关键服务的失败和超时，确保即使在下游问题的情况下，我们也能快速给出合理的响应。对下游服务的任何单个请求都不会超过 1 秒，这为我们服务的速度提供了一个大致的上限。然而，虽然我们已经创建了一些相当稳健的东西，但我们仍然有几种方法可以使它对问题更加有弹性。

### 10.3.4 重试失败的请求

我们第一次实现的一个问题是它悲观地假设如果我们从服务中获得异常，我们假设我们无法获取结果并继续前进。虽然这可能是合理的，但服务的问题可能是瞬时的。例如，可能有网络中断很快就会消失，可能有我们使用的任何负载均衡器的临时问题，或者可能有其他一系列的临时问题。

在这些情况下，在重试之间有短暂的延迟重试几次是有意义的。这给错误一个清除的机会，并且可以给我们用户提供比我们悲观地看待失败时更多的数据。当然，这也伴随着我们的用户需要等待更长的时间，可能只是为了看到他们本可以避免的相同失败。

为了实现这个功能，`wait_for`协程函数是一个完美的候选者。它将抛出我们遇到的任何异常，并允许我们指定一个超时。如果我们超过了那个超时，它将抛出一个`TimeoutException`并取消我们开始的任务。让我们尝试创建一个可重用的重试协程，为我们做这件事。我们将创建一个`retry`协程函数，它接受协程以及重试的次数。如果我们传递的协程失败或超时，我们将重试直到达到我们指定的次数。

列表 10.9 重试协程

```
import asyncio
import logging
from typing import Callable, Awaitable

class TooManyRetries(Exception):
    pass

async def retry(coro: Callable[[], Awaitable],
                max_retries: int,
                timeout: float,
                retry_interval: float):
    for retry_num in range(0, max_retries):
        try:
            return await asyncio.wait_for(coro(), timeout=timeout)                                           ❶
        except Exception as e:
            logging.exception(f'Exception while waiting (tried {retry_num} times), retrying.', exc_info=e)   ❷
            await asyncio.sleep(retry_interval)
    raise TooManyRetries()                                                                                   ❸
```

❶ 等待指定超时时间内的响应。

❷ 如果我们遇到异常，记录它并等待重试间隔。

❸ 如果我们失败次数过多，抛出异常以表示这一点。

在前面的列表中，我们首先创建了一个自定义异常类，当我们在最大重试次数后仍然失败时，我们将抛出这个异常。这将允许任何调用者捕获这个异常，并按他们的方式处理这个特定问题。`retry`协程接受几个参数。第一个参数是一个返回可等待对象的调用项；这是我们将会重试的协程。第二个参数是我们想要重试的次数，最后的参数是失败后等待重试的间隔和超时。我们创建了一个循环，将协程包装在`wait_for`中，如果这个循环成功完成，我们返回结果并退出函数。如果有错误、超时或其他情况，我们捕获异常，记录它，并在等待指定的时间间隔后再次重试。如果我们的循环在没有无错误调用我们的协程的情况下完成，我们将抛出一个`TooManyRetries`异常。

我们可以通过创建几个表现出我们想要处理的失败行为的协程来测试这一点。首先是一个总是抛出异常的协程，其次是总是超时的协程。

列表 10.10 测试重试协程

```
import asyncio
from chapter_10.listing_10_9 import retry, TooManyRetries

async def main():
    async def always_fail():
        raise Exception("I've failed!")

    async def always_timeout():
        await asyncio.sleep(1)

    try:
        await retry(always_fail,
                    max_retries=3,
                    timeout=.1,
                    retry_interval=.1)
    except TooManyRetries:
        print('Retried too many times!')

    try:
        await retry(always_timeout,
                    max_retries=3,
                    timeout=.1,
                    retry_interval=.1)
    except TooManyRetries:
        print('Retried too many times!')

asyncio.run(main())
```

对于两次重试，我们定义了 100 毫秒的超时和重试间隔，以及最大重试次数为三次。这意味着我们给协程 100 毫秒的时间来完成，如果它没有在规定时间内完成，或者失败了，我们将在尝试再次之前等待 100 毫秒。运行此列表，你应该看到每个协程尝试运行三次，最后打印出`Retried` `too` `many` `times!`，输出类似于以下内容（为了简洁省略了跟踪回溯）：

```
ERROR:root:Exception while waiting (tried 1 times), retrying.
Exception: I've failed!
ERROR:root:Exception while waiting (tried 2 times), retrying.
Exception: I've failed!
ERROR:root:Exception while waiting (tried 3 times), retrying.
Exception: I've failed!
Retried too many times!
ERROR:root:Exception while waiting (tried 1 times), retrying.
ERROR:root:Exception while waiting (tried 2 times), retrying.
ERROR:root:Exception while waiting (tried 3 times), retrying.
Retried too many times!
```

使用这个方法，我们可以在我们的产品后端前端添加一些简单的重试逻辑。例如，假设我们想在将产品、购物车和收藏服务初始请求的重试次数达到几次之前，才认为它们的错误是不可恢复的。我们可以通过将每个请求包裹在重试协程中来实现这一点：

```
product_request = functools.partial(session.get, f'{PRODUCT_BASE}/products')
favorite_request = functools.partial(session.get, f'{FAVORITE_BASE}/users/5/favorites')
cart_request = functools.partial(session.get, f'{CART_BASE}/users/5/cart')

products = asyncio.create_task(retry(product_request,
                                     max_retries=3,
                                     timeout=.1,
                                     retry_interval=.1))

favorites = asyncio.create_task(retry(favorite_request,
                                      max_retries=3,
                                      timeout=.1,
                                      retry_interval=.1))

cart = asyncio.create_task(retry(cart_request,
                                 max_retries=3,
                                 timeout=.1,
                                 retry_interval=.1))

requests = [products, favorites, cart]
done, pending = await asyncio.wait(requests, timeout=1.0)
```

在这个例子中，我们尝试每个服务最多三次。这使我们能够从可能短暂的服务问题中恢复过来。虽然这是一个改进，但还有一个可能损害我们服务的潜在问题。例如，如果我们的产品服务总是超时怎么办？

### 10.3.5 断路器模式

我们实现中仍然存在的问题是，当一个服务持续缓慢到总是超时。这可能会发生在下游服务负载过高、存在其他网络问题或众多其他应用程序或网络错误的情况下。

你可能会想问，“嗯，我们的应用程序优雅地处理了超时；用户在看到错误或获取部分数据之前不会等待超过 1 秒钟，那问题在哪里？”你提出这个问题是正确的。然而，尽管我们已经设计我们的系统具有鲁棒性和弹性，但请考虑用户体验。例如，如果购物车服务遇到问题，总是需要 1 秒钟才能超时，这意味着所有用户都将被困在等待 1 秒钟以获取服务结果。

在这种情况下，由于购物车服务的问题可能会持续一段时间，任何撞击我们的后端前端的人都会被困在等待 1 秒钟，而我们*知道*这个问题极有可能发生。我们有没有一种方法可以短路一个可能失败的调用，这样我们就不必给用户造成不必要的延迟？

处理这种情况有一个恰如其分的模式，称为*断路器模式*。这个模式由 Michael Nygard 的书籍《Release It*》（The Pragmatic Bookshelf，2017 年）普及，它允许我们“断开电路”，当我们在每个时间段内遇到指定数量的错误时，我们可以使用这个模式绕过缓慢的服务，直到它的问题得到解决，确保我们对用户的响应尽可能快。

与电气断路器类似，基本的断路器模式有两个与其相关的状态，这与您电气面板上的正常断路器相同：开启状态和关闭状态。关闭状态是一个愉快的路径；我们向服务发出请求，它正常返回。开启状态发生在电路跳闸时。在这个状态下，我们不会麻烦去调用服务，因为我们知道它有问题；相反，我们立即返回一个错误。断路器模式阻止我们将电力发送到不良服务。除了这两个状态之外，还有一个“半开启”状态。这发生在我们在开启状态一段时间后。在这个状态下，我们发出单个请求来检查服务的问题是否已解决。如果是，我们关闭断路器；如果不是，我们保持它开启。为了使我们的示例简单，我们将跳过半开启状态，只关注关闭和开启状态，如图 10.3 所示。

![10-03](img/10-03.png)

图 10.3 在两次失败后打开的断路器。一旦打开，所有请求将立即失败。

让我们实现一个简单的断路器来理解它是如何工作的。我们将允许断路器的用户指定一个时间窗口和最大失败次数。如果在时间窗口内发生的错误超过最大次数，我们将打开断路器并使其他任何调用失败。我们将通过一个类来实现这一点，该类接受我们希望运行的协程并跟踪我们处于开启还是关闭状态。

列表 10.11 一个简单的断路器

```
import asyncio
from datetime import datetime, timedelta

class CircuitOpenException(Exception):
    pass

class CircuitBreaker:

    def __init__(self,
                 callback,
                 timeout: float,
                 time_window: float,
                 max_failures: int,
                 reset_interval: float):
        self.callback = callback
        self.timeout = timeout
        self.time_window = time_window
        self.max_failures = max_failures
        self.reset_interval = reset_interval
        self.last_request_time = None
        self.last_failure_time = None
        self.current_failures = 0

    async def request(self, *args, **kwargs):                   ❶
        if self.current_failures >= self.max_failures:
            if datetime.now() > self.last_request_time + timedelta(seconds=self.reset_interval):
                self._reset('Circuit is going from open to closed, resetting!')
                return await self._do_request(*args, **kwargs)
            else:
                print('Circuit is open, failing fast!')
                raise CircuitOpenException()
        else:
            if self.last_failure_time and datetime.now() > self.last_failure_time + timedelta(seconds=self.time_window):
                self._reset('Interval since first failure elapsed, resetting!')
            print('Circuit is closed, requesting!')
            return await self._do_request(*args, **kwargs)

    def _reset(self, msg: str):                                ❷
        print(msg)
        self.last_failure_time = None
        self.current_failures = 0

    async def _do_request(self, *args, **kwargs):              ❸
        try:
            print('Making request!')
            self.last_request_time = datetime.now()
            return await asyncio.wait_for(self.callback(*args, **kwargs), timeout=self.timeout)
        except Exception as e:
            self.current_failures = self.current_failures + 1
            if self.last_failure_time is None:
                self.last_failure_time = datetime.now()
            raise
```

❶ 发出请求，如果我们的失败计数超过，则快速失败。

❷ 重置我们的计数器和最后失败时间。

❸ 发出请求，同时跟踪我们发生的失败次数和它们最后一次发生的时间。

我们的断路器类接受五个构造函数参数。前两个是我们希望与断路器一起运行的回调和一个 `timeout`，它表示我们允许回调运行多长时间，如果超时则失败。接下来的三个参数与处理失败和重置有关。`max_failure` 参数是在 `time_window` 秒内我们将在打开断路器之前容忍的最大失败次数。`reset_interval` 参数是在发生 `max_failure` 次失败后，我们等待多少秒将断路器从开启状态重置为关闭状态。

然后，我们定义一个协程方法 `request`，它调用我们的回调并跟踪我们发生的失败次数。如果没有错误，它将返回回调的结果。当我们有失败时，我们在计数器 `failure_count` 中跟踪这一点。如果失败计数超过我们在指定时间间隔内设置的 `max_failure` 阈值，任何进一步的 `request` 调用将引发 `CircuitOpenException`。如果重置间隔已过，我们将 `failure_count` 重置为零并再次开始发出请求（如果我们的断路器是关闭的，这可能是未知的）。

现在，让我们通过一个简单的示例应用程序来看看我们的断路器是如何工作的。我们将创建一个`slow_callback`协程，它将暂停 2 秒钟。然后我们将在断路器中使用它，设置一个短暂的超时，这将使我们能够轻松地触发断路器。

列表 10.12 断路器的工作情况

```
import asyncio
from chapter_10.listing_10_11 import CircuitBreaker
async def main():
    async def slow_callback():
        await asyncio.sleep(2)

    cb = CircuitBreaker(slow_callback,
                        timeout=1.0,
                        time_window=5,
                        max_failures=2,
                        reset_interval=5)

    for _ in range(4):
        try:
            await cb.request()
        except Exception as e:
            pass

    print('Sleeping for 5 seconds so breaker closes...')
    await asyncio.sleep(5)

    for _ in range(4):
        try:
            await cb.request()
        except Exception as e:
            pass

asyncio.run(main())
```

在前面的列表中，我们创建了一个具有 1 秒超时的断路器，它在 5 秒间隔内容忍两次失败，并在断路器打开后 5 秒重置。然后我们尝试快速向断路器发送四个请求。前两个应该在 1 秒后因超时而失败，然后后续的每次调用都会立即失败，因为断路器是打开的。然后我们暂停 5 秒；这允许断路器的`reset_interval`过期，因此它应该回到关闭状态并开始再次调用我们的回调。运行此程序，您应该看到以下输出：

```
Circuit is closed, requesting!
Circuit is closed, requesting!
Circuit is open, failing fast!
Circuit is open, failing fast!
Sleeping for 5 seconds so breaker closes...
Circuit is going from open to closed, requesting!
Circuit is closed, requesting!
Circuit is open, failing fast!
Circuit is open, failing fast!
```

现在我们有一个简单的实现，我们可以将其与我们的重试逻辑结合起来，并在我们的后端前端中使用它。由于我们故意使我们的库存服务运行缓慢以模拟现实生活中的遗留服务，这是添加断路器的自然位置。我们将设置 500 毫秒的超时，并在 1 秒内容忍五次失败，之后我们将设置 30 秒的重置间隔。我们需要将我们的`get_inventory`函数重写为一个协程来完成此操作，如下所示：

```
async def get_inventory(session: ClientSession, product_id: str):
    url = f"{INVENTORY_BASE}/products/{product_id}/inventory"
    return await session.get(url)

inventory_circuit = CircuitBreaker(get_inventory, timeout=.5, time_window=5.0, max_failures=3, reset_interval=30)
```

然后，在我们的`all_products`协程中，我们需要更改我们创建库存服务请求的方式。我们将创建一个任务，调用我们的库存断路器而不是`get_inventory`协程：

```
inventory_tasks_to_pid = {
  asyncio.create_task(inventory_circuit.request(session, product['product_id'])): product['product_id']
  for product in product_response
}

inventory_done, inventory_pending = await asyncio.wait(inventory_tasks_to_pid.keys(), timeout=1.0)
```

一旦我们做出这些更改，您应该在几次调用后看到调用时间降低到产品的后端前端。由于我们正在模拟一个在负载下运行缓慢的库存服务，我们最终会因几个超时而触发断路器，然后任何后续的调用都不会再向库存服务发送请求，直到断路器重置。现在，我们的后端前端服务在面对缓慢且易出错的库存服务时更加健壮。如果需要，我们也可以将其应用于所有其他调用，以提高它们的稳定性。

在这个例子中，我们实现了一个非常简单的断路器来演示它是如何工作的以及如何使用 asyncio 来构建它。这个模式有几种现有的实现，具有许多其他可调整以适应您特定需求的功能。如果您正在考虑这个模式，请在自己实现之前花些时间研究可用的断路器库。

## 摘要

+   与单体应用相比，微服务具有许多优势，包括但不限于独立可伸缩性和可部署性。

+   后端前端模式是一种微服务模式，它聚合了来自多个下游服务的调用。我们已经学习了如何将微服务架构应用于电子商务用例，使用 aiohttp 创建了多个独立的服务。

+   我们已经使用了 `asyncio` 实用函数，如 `wait`，以确保我们的前后端服务在面对下游服务失败时仍保持弹性和响应能力。

+   我们创建了一个实用工具，用于管理使用 `asyncio` 和 `aiohttp` 的 HTTP 请求的重试。

+   我们实现了一个基本的断路器模式，以确保服务故障不会对其他服务产生负面影响。
