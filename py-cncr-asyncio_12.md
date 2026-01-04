# 12 异步队列

本章涵盖

+   异步队列

+   使用队列进行生产者-消费者工作流程

+   在 Web 应用中使用队列

+   异步优先队列

+   异步 LIFO 队列

当设计用于处理事件或其他类型数据的应用程序时，我们通常需要一个机制来存储这些事件并将它们分配给一组工作者。这些工作者可以基于这些事件并发地执行我们需要的任何操作，从而节省时间，而不是按顺序处理事件。asyncio 提供了一个异步队列实现，使我们能够做到这一点。我们可以将数据块添加到队列中，并让多个工作者并发运行，从队列中提取数据并处理它，当数据可用时。

这些通常被称为 *生产者-消费者工作流程*。某物产生我们需要处理的数据或事件；处理这些工作项可能需要很长时间。队列还可以帮助我们传输长时间运行的任务，同时保持响应的用户界面。我们将项目放入队列以供以后处理，并通知用户我们在后台开始这项工作。异步队列还有一个额外的优点，即提供了一种限制并发的机制，因为每个队列通常允许有限数量的工作者任务。这可以用于我们需要以类似于第十一章中看到的信号量方式限制并发的情况。

在本章中，我们将学习如何使用 asyncio 队列来处理生产者-消费者工作流程。我们将首先通过构建一个以收银员作为消费者的示例杂货店队列来掌握基础知识。然后，我们将将其应用于订单管理 Web API，展示如何快速响应用户，同时让队列在后台处理工作。我们还将学习如何按优先级顺序处理任务，这在需要首先处理某个任务（尽管它是在队列中较晚放入的）时非常有用。最后，我们将探讨 LIFO（后进先出）队列，并了解异步队列的缺点。

## 12.1 异步队列基础

队列是一种 FIFO 数据结构。换句话说，当我们请求下一个元素时，队列中的第一个元素是第一个离开队列的元素。它们与你在杂货店结账时参与的队列没有太大区别。你在队伍的最后加入，等待收银员为你前面的人结账。一旦他们为某人结账，你就向上移动到队列中，而后来加入的人则在你后面等待。然后，当你成为队列中的第一个时，你结账并完全离开队列。

我们所描述的结账队列是一个同步工作流程。一次只有一个收银员为一位顾客结账。如果我们重新构想队列以更好地利用并发性，使其更像超市结账流程会怎样？不再是只有一个收银员，而是会有多个收银员和单个队列。每当有收银员空闲时，他们就可以示意下一位顾客到结账柜台。这意味着除了多个收银员同时结账顾客外，还有多个收银员同时引导顾客从队列中。

这就是异步队列让我们能够做到的核心。我们将多个等待处理的工作项添加到队列中。然后，当多个工作人员有空闲时间执行任务时，他们会从队列中拉取项目。

让我们通过构建我们的超市示例来探索这一点。我们将把工作人员任务视为收银员，而“工作项”将是需要结账的顾客。我们将实现具有收银员需要扫描的个别产品列表的顾客。一些项目扫描时间较长；例如，香蕉需要称重并输入其 SKU 代码。酒精饮料需要经理检查顾客的身份证。

对于我们的超市结账场景，我们将实现几个数据类来表示产品，使用整数表示收银员结账所需的时间（以秒为单位）。我们还将构建一个顾客类，其中包含他们想要购买的随机产品集合。然后，我们将这些顾客放入 asyncio 队列中以表示我们的结账队列。我们还将创建几个工作人员任务来表示我们的收银员。这些任务将从队列中拉取顾客，遍历他们的所有产品，并暂停所需时间以模拟结账过程。

列表 12.1 超市结账队列

```
import asyncio
from asyncio import Queue
from random import randrange
from typing import List

class Product:
    def __init__(self, name: str, checkout_time: float):
        self.name = name
        self.checkout_time = checkout_time

class Customer:
    def __init__(self, customer_id: int, products: List[Product]):
        self.customer_id = customer_id
        self.products = products

async def checkout_customer(queue: Queue, cashier_number: int):
    while not queue.empty():                                              ❶
        customer: Customer = queue.get_nowait()
        print(f'Cashier {cashier_number} '
              f'checking out customer '
              f'{customer.customer_id}')
        for product in customer.products:                                 ❷
            print(f"Cashier {cashier_number} "
                  f"checking out customer "
                  f"{customer.customer_id}'s {product.name}")
            await asyncio.sleep(product.checkout_time)
        print(f'Cashier {cashier_number} '
              f'finished checking out customer '
              f'{customer.customer_id}')
        queue.task_done()

async def main():
    customer_queue = Queue()

    all_products = [Product('beer', 2),
                    Product('bananas', .5),
                    Product('sausage', .2),
                    Product('diapers', .2)]

    for i in range(10):                                                   ❸
        products = [all_products[randrange(len(all_products))]
                    for _ in range(randrange(10))]
        customer_queue.put_nowait(Customer(i, products))
    cashiers = [asyncio.create_task(checkout_customer(customer_queue, i)) ❹
                for i in range(3)]                                        ❹
    await asyncio.gather(customer_queue.join(), *cashiers)

asyncio.run(main())
```

❶ 如果队列中有顾客，则持续检查顾客结账。

❷ 检查每位顾客的产品。

❸ 创建 10 个具有随机产品的顾客。

❹ 创建三个“收银员”或工作人员任务以检查顾客结账。

在前面的列表中，我们创建了两个数据类：一个用于产品，另一个用于超市顾客。一个产品由产品名称和收银员将该商品输入收银机所需的时间（以秒为单位）组成。顾客有一些产品要带给收银员购买。我们还定义了一个`checkout_` `customer` 协程函数，该函数负责处理顾客结账的工作。当我们的队列中有顾客时，它使用`queue.get_nowait()`从队列前端拉取一个顾客，并使用`asyncio.sleep`模拟扫描商品所需的时间。一旦顾客结账完成，我们调用`queue.task_done`。这向队列发出信号，表示我们的工作线程已经完成了当前的工作项。在`Queue`类内部，当我们从队列中获取一个项目时，计数器会增加一个，以跟踪剩余未完成的任务数量。当我们调用`task_done`时，我们告诉队列我们已经完成，它会将这个计数器减一（为什么我们需要这样做将在我们讨论`join`时变得有意义）。

在我们的主协程函数中，我们创建了一个可用产品的列表，并生成了 10 位顾客，每位顾客都有随机生成的产品。我们还创建了三个用于`checkout_customer`协程的工作线程任务，这些任务存储在一个名为`cashiers`的列表中，这相当于我们想象中的超市中的三位收银员。最后，我们使用`gather`等待收银员`checkout_customer`任务完成，同时使用`customer_queue.join()`协程。我们使用`gather`是为了让收银员任务中的任何异常都能上升到我们的主协程函数。`join`协程会阻塞，直到队列为空且所有顾客都已结账。当内部待处理工作项的计数器达到零时，队列被认为是空的。因此，在您的工人中调用`task_done`非常重要。如果您不这样做，`join`协程可能会收到队列的错误视图，并且可能永远不会终止。

虽然顾客的商品是随机生成的，但你应该看到类似以下输出的结果，显示每个工作任务（收银员）正在并行地从队列中结账顾客：

```
Cashier 0 checking out customer 0
Cashier 0 checking out customer 0's sausage
Cashier 1 checking out customer 1
Cashier 1 checking out customer 1's beer
Cashier 2 checking out customer 2
Cashier 2 checking out customer 2's bananas
Cashier 0 checking out customer 0's bananas
Cashier 2 checking out customer 2's sausage
Cashier 0 checking out customer 0's sausage
Cashier 2 checking out customer 2's bananas
Cashier 0 finished checking out customer 0
Cashier 0 checking out customer 3
```

我们的三位收银员开始并行地从队列中结账顾客。一旦他们完成了一个顾客的结账，他们就会从队列中拉取另一个顾客，直到队列为空。

你可能会注意到，我们将项目放入队列和检索它们的函数名称很奇怪：`get_nowait`和`put_nowait`。为什么每个方法的末尾都有`nowait`？从队列中获取和检索项目有两种方式：一种是协程，它会阻塞，另一种是非阻塞的，是常规方法。`get_nowait`和`put_nowait`变体立即执行非阻塞方法调用并返回。为什么我们需要阻塞队列的插入或检索？

答案在于我们如何处理队列的上限和下限。这描述了当队列中有太多项目（上限）时会发生什么，以及当队列中没有项目（下限）时会发生什么。

回到我们的超市队列示例，让我们用`get`和`put`的协程版本来解决两个不太符合现实的问题。

+   很可能不会只有一条由 10 名顾客组成的队伍同时出现，一旦队伍空了，收银员就会完全停止工作。

+   我们的客户队列可能不应该无限制扩展；比如说，最新款的理想游戏机刚刚上市，而你又是镇上唯一一家有售的商店。自然，大规模的恐慌随之而来，你的商店被顾客挤满了。我们可能无法在商店里容纳 5,000 名顾客，因此我们需要一种方法来拒绝他们或者让他们在外面等待。

对于第一个问题，假设我们想要重构我们的应用程序，以便每隔几秒钟随机生成一些顾客来模拟一个真实的超市队列。在我们的当前实现中，`checkout_customer`会循环直到队列不为空，并使用`get_nowait`获取一个顾客。由于我们的队列可能为空，我们不能在`not queue.empty`上循环，因为即使没有人排队，收银员也是可用的，所以我们需要在工作者协程中使用`while True`。那么当我们在队列空的时候调用`get_nowait`会发生什么呢？这可以通过几行代码轻松测试出来；我们只需创建一个空队列并调用相关的方法：

```
import asyncio
from asyncio import Queue

async def main():
    customer_queue = Queue()
    customer_queue.get_nowait()

asyncio.run(main())
```

我们的方法将抛出`asyncio.queues.QueueEmpty`异常。虽然我们可以用`try` `catch`来包装这个异常并忽略它，但这不会完全奏效，因为每次队列空的时候，我们都使工作者任务成为 CPU 密集型，不断旋转并捕获异常。在这种情况下，我们可以使用`get`协程方法。这将阻塞（以一种非 CPU 密集型的方式）直到队列中有项目可以处理，并且不会抛出异常。这相当于工作者任务空闲，等待某个顾客进入队列，在收银台处给他们分配工作。

为了解决成千上万的顾客试图同时排队的问题，我们需要考虑我们队列的界限。默认情况下，队列是无界的，它们可以增长以存储无限量的工作项。从理论上讲，这是可以接受的，但在现实世界中，系统有内存限制，因此给我们的队列设置一个上限以防止内存耗尽是一个好主意。在这种情况下，我们需要思考当我们的队列满了时我们希望的行为是什么。让我们看看当我们创建一个只能容纳一个项目并且尝试用`put_nowait`添加第二个项目时会发生什么：

```
import asyncio
from asyncio import Queue

async def main():
    queue = Queue(maxsize=1)

    queue.put_nowait(1)
    queue.put_nowait(2)

asyncio.run(main())
```

在这种情况下，与`get_nowait`类似，`put_nowait`会抛出一个类型为`asyncio.queues.QueueFull`的异常。与`get`一样，还有一个名为`put`的协程方法。此方法将阻塞，直到队列中有空间。考虑到这一点，让我们重构我们的顾客示例，使用`get`和`put`的协程变体。

列表 12.2 使用协程队列方法

```
import asyncio
from asyncio import Queue
from random import randrange

class Product:
    def __init__(self, name: str, checkout_time: float):
        self.name = name
        self.checkout_time = checkout_time

class Customer:
    def __init__(self, customer_id, products):
        self.customer_id = customer_id
        self.products = products

async def checkout_customer(queue: Queue, cashier_number: int):
    while True:
        customer: Customer = await queue.get()
        print(f'Cashier {cashier_number} '
              f'checking out customer '
              f'{customer.customer_id}')
        for product in customer.products:
            print(f"Cashier {cashier_number} "
                  f"checking out customer "
                  f"{customer.customer_id}'s {product.name}")
            await asyncio.sleep(product.checkout_time)
        print(f'Cashier {cashier_number} '
              f'finished checking out customer '
              f'{customer.customer_id}')
        queue.task_done()

def generate_customer(customer_id: int) -> Customer:    ❶
    all_products = [Product('beer', 2),
                    Product('bananas', .5),
                    Product('sausage', .2),
                    Product('diapers', .2)]
    products = [all_products[randrange(len(all_products))]
                for _ in range(randrange(10))]
    return Customer(customer_id, products)

async def customer_generator(queue: Queue):             ❷
    customer_count = 0

    while True:
        customers = [generate_customer(i)
                     for i in range(customer_count,
                     customer_count + randrange(5))]
        for customer in customers:
            print('Waiting to put customer in line...')
            await queue.put(customer)
            print('Customer put in line!')
        customer_count = customer_count + len(customers)
        await asyncio.sleep(1)

async def main():
    customer_queue = Queue(5)

    customer_producer = asyncio.create_task(customer_generator(customer_queue))

    cashiers = [asyncio.create_task(checkout_customer(customer_queue, i))
                for i in range(3)]

    await asyncio.gather(customer_producer, *cashiers)

asyncio.run(main())
```

❶ 生成一个随机顾客。

❷ 每秒生成几个随机顾客。

在前面的列表中，我们创建了一个`generate_customer`协程，它使用随机产品列表创建一个顾客。与此同时，我们创建了一个`customer_generator`协程函数，它每秒生成一到五个随机顾客，并使用`put`将它们添加到队列中。因为我们使用了协程`put`，如果我们的队列已满，`customer_generator`将阻塞，直到队列中有空闲空间。具体来说，这意味着如果队列中有五个顾客，而*生产者*试图添加第六个顾客，队列将阻塞，直到有空间被收银员结账释放出来。我们可以将`customer_generator`视为我们的*生产者*，因为它为收银员生成顾客。

我们还将`checkout_customer`重构为无限运行，因为当队列空时，我们的收银员仍然处于待命状态。然后，我们将`checkout_customer`重构为使用队列`get`协程，如果队列中没有顾客，协程将阻塞。然后，在我们的主协程中，我们创建一个队列，一次允许五个顾客排队，并创建三个并发运行的`checkout_customer`任务。我们可以将收银员视为我们的*消费者*；他们从队列中消费顾客进行结账。

此代码随机生成顾客，但最终，队列应该填满到收银员处理顾客的速度赶不上生产者创建顾客的速度。因此，我们将看到类似以下输出的情况，其中生产者等待将顾客添加到队列中，直到有顾客完成结账：

```
Waiting to put customer in line...
Cashier 1 checking out customer 7's sausage
Cashier 1 checking out customer 7's diapers
Cashier 1 checking out customer 7's diapers
Cashier 2 finished checking out customer 5
Cashier 2 checking out customer 9
Cashier 2 checking out customer 9's bananas
Customer put in line!
```

我们现在已经了解了异步队列的基本工作原理，但由于我们在日常工作中通常不会构建超市模拟，让我们看看一些现实世界的场景，以了解我们如何在真正可能构建的应用程序中应用这些原理。

### 12.1.1 网络应用中的队列

当我们有一个可能耗时的操作可以在后台运行时，队列在 Web 应用中非常有用。如果我们在这个 Web 请求的主协程中运行这个操作，我们将阻塞对用户的响应，直到操作完成，这可能会导致最终用户得到一个缓慢、无响应的页面。

假设我们是电子商务组织的一部分，并且我们正在使用一个慢速订单管理系统进行操作。处理一个订单可能需要几秒钟，但我们不希望用户等待响应来确认他们的订单已被放置。此外，订单管理系统处理负载的能力不佳，因此我们希望限制并发请求的数量。在这种情况下，队列可以解决这两个问题。正如我们之前看到的，队列可以在添加更多元素之前有一个最大元素数，这意味着如果我们有一个上限的队列，我们最多会有我们创建的并发消费者任务的数量。这为并发提供了一个自然的限制。

队列还解决了用户等待响应时间过长的问题。将元素放入队列是瞬时的，这意味着我们可以立即通知用户他们的订单已被放置，从而提供快速的用户体验。当然，在现实世界中，这可能会打开后台任务失败而用户未得到通知的潜在可能性，因此你需要某种形式的数据持久性和逻辑来对抗这种情况。

为了尝试这个功能，让我们创建一个简单的使用 aiohttp 的 Web 应用程序，该程序使用队列来运行后台任务。我们将通过使用`asyncio.sleep`来模拟与慢速订单管理系统交互。在现实世界的微服务架构中，你可能会使用 aiohttp 或类似的库通过 REST 进行通信，但为了简单起见，我们将使用`sleep`。

我们将创建一个 aiohttp 启动钩子来创建我们的队列以及一组将与慢速服务交互的工作任务。我们还将创建一个`HTTP` `POST`端点/订单，该端点将订单放入队列（在这里，我们将为我们的工作任务生成一个随机数来`sleep`以模拟慢速服务）。一旦订单被放入队列，我们将返回`HTTP` `200`和一个消息，表明订单已被放置。

我们还会在 aiohttp 的关闭钩子中添加一些优雅的关闭逻辑，因为如果我们的应用程序关闭，我们可能仍然有一些订单正在处理。在关闭钩子中，我们将等待直到任何忙碌的工作者完成。

列表 12.3 使用 Web 应用程序的队列

```
import asyncio
from asyncio import Queue, Task
from typing import List
from random import randrange
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_request import Request
from aiohttp.web_response import Response

routes = web.RouteTableDef()

QUEUE_KEY = 'order_queue'
TASKS_KEY = 'order_tasks'

async def process_order_worker(worker_id: int, queue: Queue):       ❶
    while True:
        print(f'Worker {worker_id}: Waiting for an order...')
        order = await queue.get()
        print(f'Worker {worker_id}: Processing order {order}')
        await asyncio.sleep(order)
        print(f'Worker {worker_id}: Processed order {order}')
        queue.task_done()

@routes.post('/order')
async def place_order(request: Request) -> Response:
    order_queue = app[QUEUE_KEY]
    await order_queue.put(randrange(5))                            ❷
    return Response(body='Order placed!')
async def create_order_queue(app: Application):                    ❸
    print('Creating order queue and tasks.')
    queue: Queue = asyncio.Queue(10)
    app[QUEUE_KEY] = queue
    app[TASKS_KEY] = [asyncio.create_task(process_order_worker(i, queue))
                      for i in range(5)]

async def destroy_queue(app: Application):                         ❹
    order_tasks: List[Task] = app[TASKS_KEY]
    queue: Queue = app[QUEUE_KEY]
    print('Waiting for pending queue workers to finish....')
    try:
        await asyncio.wait_for(queue.join(), timeout=10)
    finally:
        print('Finished all pending items, canceling worker tasks...')
        [task.cancel() for task in order_tasks]

app = web.Application()
app.on_startup.append(create_order_queue)
app.on_shutdown.append(destroy_queue)

app.add_routes(routes)
web.run_app(app)
```

❶ 从队列中获取一个订单，并处理它。

❷ 将订单放入队列，并立即响应用户。

❸ 创建一个最大容量为 10 个元素的队列，并创建 5 个工作任务。

❹ 等待任何忙碌的任务完成。

在前面的列表中，我们首先创建了一个`process_order_worker`协程。这个协程从队列中拉取一个项目，在这个例子中是一个整数，并为此时间量暂停以模拟与慢速订单管理系统的交互。这个协程将永远循环，不断地从队列中拉取项目并处理它们。

然后，我们创建协程来设置和拆除队列，分别是 `create_order_queue` 和 `destroy_order_queue`。创建队列很简单，因为我们创建了一个最多包含 10 个元素的 asyncio 队列，并创建了五个工作任务，将它们存储在我们的 `Application` 实例中。

拆除队列稍微复杂一些。我们首先使用 `Queue.join` 等待队列完成所有元素的处理。由于我们的应用程序正在关闭，它将不再处理任何 HTTP 请求，因此不会有其他订单进入我们的队列。这意味着队列中已经存在的任何内容都将由工作进程处理，而工作进程当前正在处理的内容也将完成。我们还用超时为 10 秒的 `wait_for` 包装了 `join`。这是一个好主意，因为我们不希望一个失控的任务花费很长时间阻止我们的应用程序关闭。

最后，我们定义我们的应用程序 `route`。我们在 `/order` 路径创建了一个 POST 端点。此端点创建一个随机延迟并将其添加到队列中。一旦我们将订单添加到队列中，我们就向用户响应 HTTP 200 状态码和一条简短的消息。请注意，我们使用了 `put` 协程变体，这意味着如果我们的队列已满，请求将阻塞，直到消息进入队列，这可能需要一些时间。您可能想使用 `put_nowait` 变体，然后响应 HTTP 500 错误或其他错误代码，要求调用者稍后再试。在这里，我们权衡了请求可能需要一些时间，以便我们的订单始终进入队列。您的应用程序可能需要“快速失败”行为，因此在队列满时响应错误可能是您用例的正确行为。

使用这个队列，只要队列不满，我们的订单端点在订单提交后几乎会立即响应。这为最终用户提供了快速而流畅的订购体验——希望这能让他们回来购买更多商品。

在使用 asyncio 队列的 Web 应用程序时，需要记住队列的故障模式。如果我们的 API 实例由于某种原因崩溃，例如内存不足，或者我们需要重新启动服务器以重新部署我们的应用程序，那会怎样？在这种情况下，我们会在队列中丢失任何未处理的订单，因为它们只存储在内存中。有时，队列中丢失一个项目并不是什么大问题，但如果是客户订单，可能就不是这样了。

asyncio 队列不提供现成的任务持久性或队列持久性的概念。如果我们希望队列中的任务能够抵御这些类型的故障，我们需要在某个地方引入一个保存我们任务的方法，例如数据库。然而，更正确的方法是使用 asyncio 之外的单独队列，该队列支持任务持久性。Celery 和 RabbitMQ 是两个可以将任务持久化到磁盘的任务队列示例。

当然，使用独立的架构队列会带来额外的复杂性。在持久队列和持续任务的情况下，这也带来了性能挑战，需要将数据持久化到磁盘。为了确定最适合您应用程序的架构，您需要仔细权衡仅内存中的 asyncio 队列与独立架构组件之间的权衡。

### 12.1.2 网页爬虫队列

消费者任务也可以是生产者，如果我们的消费者生成更多工作以放入队列中。以一个访问特定页面所有链接的网页爬虫为例。你可以想象一个工作员下载并扫描页面以查找链接。一旦工作员找到链接，它可以将它们添加到队列中。这使得其他可用的工作员可以将链接拉入队列并并发访问它们，将它们遇到的任何链接重新添加到队列中。

让我们构建一个执行此操作的爬虫。我们将创建一个无界队列（如果您担心内存溢出，您可能希望将其限制），它将包含要下载的 URL。然后，我们的工作员将从队列中拉取 URL 并使用 aiohttp 下载它们。一旦我们下载了它们，我们将使用一个流行的 HTML 解析器 Beautiful Soup，以提取链接并将其放回队列中。

至少在这个应用程序中，我们不想扫描整个互联网，所以我们只会扫描从根页面出发的一定数量的页面。我们将称之为“最大深度”；如果我们的最大深度设置为三，这意味着我们只会跟随距离根页面三页的链接。

要开始，让我们使用以下命令安装 Beautiful Soup 版本 4.9.3：

```
pip install -Iv beautifulsoup4==4.9.3
```

我们假设您对 Beautiful Soup 有一定的了解。您可以在[`www.crummy.com/software/BeautifulSoup/bs4/doc`](https://www.crummy.com/software/BeautifulSoup/bs4/doc)的文档中了解更多信息。

我们的计划是创建一个工作协程，它会从队列中拉取一页并使用 aiohttp 下载它。一旦我们完成这个操作，我们将使用 Beautiful Soup 从页面中获取所有形式为 `<a href="url">` 的链接，并将它们重新添加到队列中。

列表 12.4 基于队列的爬虫

```
import asyncio
import aiohttp
import logging
from asyncio import Queue
from aiohttp import ClientSession
from bs4 import BeautifulSoup

class WorkItem:
    def __init__(self, item_depth: int, url: str):
        self.item_depth = item_depth
        self.url = url

async def worker(worker_id: int, queue: Queue, session: ClientSession, max_depth: int):
    print(f'Worker {worker_id}')
    while True:                                                                                     ❶
        work_item: WorkItem = await queue.get()
        print(f'Worker {worker_id}: Processing {work_item.url}')
        await process_page(work_item, queue, session, max_depth)
        print(f'Worker {worker_id}: Finished {work_item.url}')
        queue.task_done()

async def process_page(work_item: WorkItem, queue: Queue, session: ClientSession, max_depth: int):  ❷
    try:
        response = await asyncio.wait_for(session.get(work_item.url), timeout=3)
        if work_item.item_depth == max_depth:
            print(f'Max depth reached, '
                  f'for {work_item.url}')
        else:
            body = await response.text()
            soup = BeautifulSoup(body, 'html.parser')
            links = soup.find_all('a', href=True)
            for link in links:
                queue.put_nowait(WorkItem(work_item.item_depth + 1,
                                          link['href']))
    except Exception as e:
        logging.exception(f'Error processing url {work_item.url}')

async def main():                                                                                   ❸
    start_url = 'http:/ /example.com'
    url_queue = Queue()
    url_queue.put_nowait(WorkItem(0, start_url))
    async with aiohttp.ClientSession() as session:
        workers = [asyncio.create_task(worker(i, url_queue, session, 3))
                   for i in range(100)]
        await url_queue.join()
        [w.cancel() for w in workers]

asyncio.run(main())
```

❶ 从队列中抓取一个 URL 以进行处理，然后开始下载它。

❷ 下载 URL 内容，并解析页面上的所有链接，将它们放回队列。

❸ 创建一个队列和 100 个工作任务来处理 URL。

在前面的列表中，我们首先定义了一个 `WorkItem` 类。这是一个简单的数据类，用于存储 URL 和该 URL 的深度。然后我们定义了我们的工作员，它会从队列中拉取一个 `WorkItem` 并调用 `process_page`。`process_page` 协程函数如果可以这样做（可能会发生超时或异常，我们只是记录并忽略）会下载 URL 的内容。然后它使用 Beautiful Soup 获取所有链接并将它们重新添加到队列中供其他工作员处理。

在我们的主协程中，我们创建队列并用第一个`WorkItem`启动它。在这个例子中，我们硬编码了 example.com，由于它是我们的根页面，其深度为 0。然后我们创建一个 aiohttp 会话并创建 100 个工作者，这意味着我们可以同时下载 100 个 URL，并将它的最大深度设置为 3。然后我们等待队列变空以及所有工作者通过`Queue.join`完成工作。一旦队列处理完毕，我们取消所有工作者任务。当你运行这段代码时，你应该会看到 100 个工作任务启动并开始从下载的每个 URL 中寻找链接，输出如下：

```
Found 1 links from http:/ / example .com
Worker 0: Finished http:/ / example .com
Worker 0: Processing https:/ /www .iana.org/domains/example
Found 68 links from https:/ /www .iana.org/domains/example
Worker 0: Finished https:/ /www .iana.org/domains/example
Worker 0: Processing /
Worker 2: Processing /domains
Worker 3: Processing /numbers
Worker 4: Processing /protocols
Worker 5: Processing /about
Worker 6: Processing /go/rfc2606
Worker 7: Processing /go/rfc6761
Worker 8: Processing http:/ /www .icann.org/topics/idn/
Worker 9: Processing http:/ /www .icann.org/
```

工作者将继续下载页面并处理链接，将它们添加到队列中，直到达到我们指定的最大深度。

通过构建一个假超市结账队列以及构建一个订单管理 API 和一个网络爬虫，我们已经看到了异步队列的基本原理。到目前为止，我们的工作者对队列中的每个元素都给予相同的权重，并且只是从队伍的前端取出一个来工作。如果我们希望某些任务即使排在队列的后面也能尽快执行，该怎么办呢？让我们看看优先队列，看看如何实现这一点。

## 12.2 优先队列

我们之前的队列示例按照 FIFO（先进先出）的顺序处理项目。排在队伍前面的人首先被处理。这在许多情况下都适用，无论是软件工程还是生活中。

然而，在某些应用中，所有任务都被视为平等的情况并不总是理想的。想象一下，我们正在构建一个数据处理管道，其中每个任务都是一个可能持续几分钟的长运行查询。假设两个任务几乎同时到达。第一个任务是一个低优先级的数据查询，但第二个是一个至关重要的数据更新，应该尽快处理。使用简单的队列，第一个任务将被处理，而更重要的第二个任务将等待第一个任务完成。想象一下，第一个任务可能需要数小时，或者如果所有工作者都很忙，第二个任务可能需要等待很长时间。

我们可以使用优先队列来解决这个问题，并让工作者首先处理最重要的任务。内部，优先队列由*堆*（使用`heapq`模块）支持，而不是像简单队列那样使用 Python 列表。要创建一个 asyncio 优先队列，我们创建一个`asyncio.PriorityQueue`的实例。

我们不会深入探讨数据结构的具体细节，但堆是一种具有每个父节点值都小于其所有子节点的属性的二叉树（参见图 12.1）。这与通常用于排序和搜索问题的二叉搜索树不同，二叉搜索树的唯一属性是节点的左子节点小于其父节点，而节点的右子节点大于其父节点。我们利用的堆属性是树中最顶端的节点总是树中最小元素。如果我们总是将最小节点作为最高优先级，那么高优先级节点将始终在队列中排在第一位。

![12-01](img/12-01.png)

图 12.1 在左侧，一个满足堆属性的二叉树；在右侧，一个不满足堆属性的二叉搜索树

我们放入队列中的工作项不太可能是普通的整数，因此我们需要某种方式来构建具有合理优先级规则的工作项。一种方法是将元组用作工作项，其中第一个元素是一个表示优先级的整数，第二个是任何任务数据。默认队列实现会查看元组的第一个值来决定优先级，最低的数字具有最高的优先级。让我们通过一个使用元组作为工作项的例子来看看优先队列的基本工作原理。

列表 12.5 使用元组的优先队列

```
import asyncio
from asyncio import Queue, PriorityQueue
from typing import Tuple

async def worker(queue: Queue):
    while not queue.empty():
        work_item: Tuple[int, str] = await queue.get()
        print(f'Processing work item {work_item}')
        queue.task_done()

async def main():
    priority_queue = PriorityQueue()

    work_items = [(3, 'Lowest priority'),
                  (2, 'Medium priority'),
                  (1, 'High priority')]

    worker_task = asyncio.create_task(worker(priority_queue))

    for work in work_items:
        priority_queue.put_nowait(work)

    await asyncio.gather(priority_queue.join(), worker_task)

asyncio.run(main())
```

在前面的列表中，我们创建了三个工作项：一个高优先级，一个中等优先级，一个低优先级。然后我们按照逆优先级顺序将它们添加到优先队列中，这意味着我们首先插入优先级最低的项，最后插入优先级最高的项。在一个普通队列中，这意味着我们会首先处理优先级最低的项，但如果我们运行这段代码，我们会看到以下输出：

```
Processing work item (1, 'High priority')
Processing work item (2, 'Medium priority')
Processing work item (3, 'Lowest priority')
```

这表明我们按照工作项的优先级顺序处理了工作项，而不是它们被插入队列的方式。元组适用于简单情况，但如果我们的工作项中有大量数据，元组可能会变得混乱且难以理解。我们是否有办法创建一种某种类型的类，使其以我们想要的方式与堆一起工作？实际上我们可以这样做，最简洁的方式是使用数据类（如果数据类不可用，我们也可以实现适当的*dunder*方法 `__lt__`, `__le__`, `__gt__`, 和 `__ge__`）。

列表 12.6 使用数据类的优先队列

```
import asyncio
from asyncio import Queue, PriorityQueue
from dataclasses import dataclass, field

@dataclass(order=True)
class WorkItem:
    priority: int
    data: str = field(compare=False)

async def worker(queue: Queue):
    while not queue.empty():
        work_item: WorkItem = await queue.get()
        print(f'Processing work item {work_item}')
        queue.task_done()

async def main():
    priority_queue = PriorityQueue()

    work_items = [WorkItem(3, 'Lowest priority'),
                  WorkItem(2, 'Medium priority'),
                  WorkItem(1, 'High priority')]

    worker_task = asyncio.create_task(worker(priority_queue))

    for work in work_items:
        priority_queue.put_nowait(work)

    await asyncio.gather(priority_queue.join(), worker_task)

asyncio.run(main())
```

在前面的列表中，我们创建了一个将 `ordered` 设置为 `True` 的 `dataclass`。然后我们添加了一个优先级整数和一个字符串数据字段，将其排除在比较之外。这意味着当我们将这些工作项添加到队列中时，它们将只按优先级字段排序。运行上面的代码，我们可以看到这是按正确的顺序处理的：

```
Processing work item WorkItem(priority=1, data='High priority')
Processing work item WorkItem(priority=2, data='Medium priority')
Processing work item WorkItem(priority=3, data='Lowest priority')
```

现在我们已经了解了优先队列的基本知识，让我们将其转换回我们之前示例中的订单管理 API。想象一下，我们有一些“高级用户”客户在我们的电子商务网站上花费了很多钱。我们想确保他们的订单总是首先被处理，以确保他们获得最佳体验。让我们调整我们之前的例子，为这些用户使用优先队列。

列表 12.7：Web 应用程序中的优先队列

```
import asyncio
from asyncio import Queue, Task
from dataclasses import field, dataclass
from enum import IntEnum
from typing import List
from random import randrange
from aiohttp import web
from aiohttp.web_app import Application
from aiohttp.web_request import Request
from aiohttp.web_response import Response

routes = web.RouteTableDef()

QUEUE_KEY = 'order_queue'
TASKS_KEY = 'order_tasks'

class UserType(IntEnum):
    POWER_USER = 1
    NORMAL_USER = 2

@dataclass(order=True)                                        ❶
class Order:
    user_type: UserType
    order_delay: int = field(compare=False)

async def process_order_worker(worker_id: int, queue: Queue):
    while True:
        print(f'Worker {worker_id}: Waiting for an order...')
        order = await queue.get()
        print(f'Worker {worker_id}: Processing order {order}')
        await asyncio.sleep(order.order_delay)
        print(f'Worker {worker_id}: Processed order {order}')
        queue.task_done()

@routes.post('/order')
async def place_order(request: Request) -> Response:
    body = await request.json()
    user_type = UserType.POWER_USER if body['power_user'] == 'True' else UserType.NORMAL_USER
    order_queue = app[QUEUE_KEY]
    await order_queue.put(Order(user_type, randrange(5)))     ❷
    return Response(body='Order placed!')

async def create_order_queue(app: Application): 
    print('Creating order queue and tasks.')
    queue: Queue = asyncio.PriorityQueue(10)
    app[QUEUE_KEY] = queue
    app[TASKS_KEY] = [asyncio.create_task(process_order_worker(i, queue))
                      for i in range(5)]

async def destroy_queue(app: Application):
    order_tasks: List[Task] = app[TASKS_KEY]
    queue: Queue = app[QUEUE_KEY]
    print('Waiting for pending queue workers to finish....')
    try:
        await asyncio.wait_for(queue.join(), timeout=10)
    finally:
        print('Finished all pending items, canceling worker tasks...')
        [task.cancel() for task in order_tasks]

app = web.Application()
app.on_startup.append(create_order_queue)
app.on_shutdown.append(destroy_queue)

app.add_routes(routes)
web.run_app(app)
```

❶ 一个表示我们的工作项的顺序类，其优先级基于用户类型。

❷ 将请求解析为订单。

前面的列表看起来与我们最初的 API 非常相似，区别在于我们使用了优先队列并创建了一个`Order`类来表示一个传入的订单。当我们收到一个订单时，我们现在期望它有一个带有“power user”标志的负载，对于 VIP 用户设置为`True`，对于其他用户设置为`False`。我们可以使用 cURL 像这样访问这个端点

```
curl -X POST -d '{"power_user":"False"}' localhost:8080/order
```

传入期望的高级用户值。如果用户是高级用户，他们的订单将总是由任何可用的工人优先于普通用户处理。

优先队列中可能出现的一个有趣的特殊情况是，当你连续添加两个具有相同优先级的工作项时会发生什么。它们是否按照它们被插入的顺序被工人处理？让我们做一个简单的例子来测试这一点。

列表 12.8：工作项优先级平局

```
import asyncio
from asyncio import Queue, PriorityQueue
from dataclasses import dataclass, field

@dataclass(order=True)
class WorkItem:
    priority: int
    data: str = field(compare=False)

async def worker(queue: Queue):
    while not queue.empty():
        work_item: WorkItem = await queue.get()
        print(f'Processing work item {work_item}')
        queue.task_done()

async def main():
    priority_queue = PriorityQueue()

    work_items = [WorkItem(3, 'Lowest priority'),
                  WorkItem(3, 'Lowest priority second'),
                  WorkItem(3, 'Lowest priority third'),
                  WorkItem(2, 'Medium priority'),
                  WorkItem(1, 'High priority')]

    worker_task = asyncio.create_task(worker(priority_queue))

    for work in work_items:
        priority_queue.put_nowait(work)

    await asyncio.gather(priority_queue.join(), worker_task)

asyncio.run(main())
```

在前面的列表中，我们首先将三个低优先级任务放入队列中。我们可能期望这些任务按照插入顺序进行处理，但当我们运行这个程序时，我们并没有得到预期的行为：

```
Processing work item WorkItem(priority=1, data='High priority')
Processing work item WorkItem(priority=2, data='Medium priority')
Processing work item WorkItem(priority=3, data='Lowest priority third')
Processing work item WorkItem(priority=3, data='Lowest priority second')
Processing work item WorkItem(priority=3, data='Lowest priority')
```

结果表明，我们以相反的顺序处理低优先级项，这是因为在底层`heapsort`算法不是一个稳定的排序算法，因为相等的项不保证在相同的插入顺序中。当优先级相同时，顺序可能不是问题，但如果你关心它，你需要添加一个平局解决键，以给你想要的排序。一种简单的方法是在工作项中添加一个项目计数，尽管你可以用很多种方法来做这件事。

列表 12.9：在优先队列中打破平局

```
import asyncio
from asyncio import Queue, PriorityQueue
from dataclasses import dataclass, field

@dataclass(order=True)
class WorkItem:
    priority: int
    order: int
    data: str = field(compare=False)

async def worker(queue: Queue):
    while not queue.empty():
        work_item: WorkItem = await queue.get()
        print(f'Processing work item {work_item}')
        queue.task_done()

async def main():
    priority_queue = PriorityQueue()

    work_items = [WorkItem(3, 1, 'Lowest priority'),
                  WorkItem(3, 2, 'Lowest priority second'),
                  WorkItem(3, 3, 'Lowest priority third'),
                  WorkItem(2, 4, 'Medium priority'),
                  WorkItem(1, 5, 'High priority')]

    worker_task = asyncio.create_task(worker(priority_queue))

    for work in work_items:
        priority_queue.put_nowait(work)

    await asyncio.gather(priority_queue.join(), worker_task)

asyncio.run(main())
```

在前面的列表中，我们向我们的`WorkItem`类添加了一个`order`字段。然后，当我们插入工作项时，我们添加一个整数来表示我们将它插入队列中的顺序。当优先级相同时，这将是我们排序的字段。在我们的例子中，这为我们提供了低优先级项所需的插入顺序：

```
Processing work item WorkItem(priority=1, order=5, data='High priority')
Processing work item WorkItem(priority=2, order=4, data='Medium priority')
Processing work item WorkItem(priority=3, order=1, data='Lowest priority')
Processing work item WorkItem(priority=3, order=2, data='Lowest priority second')
Processing work item WorkItem(priority=3, order=3, data='Lowest priority third')
```

我们现在已经看到了如何按照 FIFO 队列顺序和优先队列顺序处理工作项。如果我们想首先处理最近添加的工作项呢？接下来，让我们看看如何使用 LIFO 队列来实现这一点。

## 12.3 LIFO 队列

在计算机科学领域，LIFO 队列通常被称为*栈*。我们可以想象这些就像一副扑克筹码：当你下注时，你会从你的筹码堆顶部（或“弹出”）筹码，当你希望赢得牌时，你会将筹码放回筹码堆的顶部（或“推”上去）。这些在我们要让工作者首先处理最近添加的项目时非常有用。

我们不会构建比简单示例更多的内容来演示工作者处理元素顺序。至于何时使用 LIFO 队列，这取决于应用程序需要按什么顺序处理队列中的项目。你是否需要首先处理队列中最最近插入的项目？在这种情况下，你将想要使用 LIFO 队列。

列表 12.10 一个 LIFO 队列

```
import asyncio
from asyncio import Queue, LifoQueue
from dataclasses import dataclass, field

@dataclass(order=True)
class WorkItem:
    priority: int
    order: int
    data: str = field(compare=False)

async def worker(queue: Queue):
    while not queue.empty():
        work_item: WorkItem = await queue.get()           ❶
        print(f'Processing work item {work_item}')
        queue.task_done()

async def main():
    lifo_queue = LifoQueue()

    work_items = [WorkItem(3, 1, 'Lowest priority first'),
                  WorkItem(3, 2, 'Lowest priority second'),
                  WorkItem(3, 3, 'Lowest priority third'),
                  WorkItem(2, 4, 'Medium priority'),
                  WorkItem(1, 5, 'High priority')]

    worker_task = asyncio.create_task(worker(lifo_queue))

    for work in work_items:
        lifo_queue.put_nowait(work)                       ❷

    await asyncio.gather(lifo_queue.join(), worker_task)

asyncio.run(main())
```

❶ 从队列中获取一个项目，或者说是“弹出”它，从栈上。

❷ 将一个项目放入队列中，或者说是“推”到栈上。

在前面的列表中，我们创建了一个 LIFO 队列和一组工作项。然后我们依次将它们插入队列中，取出并处理它们。运行这个程序，你会看到以下输出：

```
Processing work item WorkItem(priority=1, order=5, data='High priority')
Processing work item WorkItem(priority=2, order=4, data='Medium priority')
Processing work item WorkItem(priority=3, order=3, data='Lowest priority third')
Processing work item WorkItem(priority=3, order=2, data='Lowest priority second')
Processing work item WorkItem(priority=3, order=1, data='Lowest priority first')
```

注意，我们在队列中处理项目的顺序与我们将它们插入队列的顺序相反。由于这是一个栈，这很有意义，因为我们首先处理队列中最最近添加的工作项。

我们现在已经看到了 asyncio 队列库所能提供的所有队列类型。使用这些队列有什么潜在的问题吗？我们是否可以在需要队列的应用程序中随时使用它们？我们将在第十三章中解决这个问题。

## 摘要

+   asyncio 队列是任务队列，在具有生成数据的协程和负责处理这些数据的协程的工作流程中非常有用。

+   队列解耦了数据生成和数据处理，因为我们可以让生产者将项目放入队列，然后多个工作者可以独立和并发地处理这些项目。

+   我们可以使用优先级队列来给某些任务赋予比其他任务更高的优先级。这在某些工作比其他工作更重要，并且应该首先处理的情况下非常有用。

+   asyncio 队列不是分布式的，不是持久的，也不是耐用的。如果你需要这些特性中的任何一个，你需要寻找一个单独的架构组件，比如 Celery 或 RabbitMQ。
