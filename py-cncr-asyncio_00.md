# 目录

## 前言

近 20 年前，我开始从事专业的软件开发工作，编写 Matlab、C++和 VB.net 代码的混合体，用于控制和分析质谱仪和其他实验室设备的数据。看到一行代码触发机器按照我的意愿移动的兴奋感一直伴随着我，从那时起，我就知道软件工程是我想要从事的职业。多年来，我逐渐转向 API 开发和分布式系统，主要关注 Java 和 Scala，并在过程中学习了很多 Python。

我在 2015 年左右开始接触 Python，主要是通过开发一个机器学习流程来处理传感器数据，并利用这些数据来做出预测——例如睡眠追踪、步数统计、坐立转换等类似活动——关于传感器的佩戴者。当时，这个机器学习流程运行缓慢，以至于变成了客户问题。我解决这个问题的方法之一是利用并发。当我深入研究 Python 中学习并发编程的知识时，我发现与我在 Java 世界中所习惯的相比，这些内容很难导航和学习。为什么多线程在 Python 中不与 Java 中的工作方式相同？使用多进程是否更合理？那么新引入的 asyncio 呢？全局解释器锁是什么，为什么存在？关于 Python 中并发主题的书籍并不多，而且大部分知识都散布在文档和一系列质量参差不齐的博客中。快进到今天，情况并没有太大变化。虽然资源更多了，但这个领域仍然稀疏、分散，并且对于想要学习并发编程的新手来说并不像应该的那样友好。

当然，在过去的几年里，发生了许多变化。当时，asyncio 还处于起步阶段，而现在已经成为了 Python 中的一个重要模块。现在，单线程并发模型和协程已经成为 Python 并发中的核心组件，除了多线程和多进程。这意味着 Python 中的并发领域已经变得更大、更复杂，而对于想要学习的人来说，仍然没有全面的学习资源。

我写这本书的动机是为了填补 Python 领域在并发主题上存在的这一空白，特别是关于 asyncio 和单线程并发。我希望让复杂且文档不足的单线程并发主题对各个技能水平的开发者更加易于理解。我还想写一本能够增强对 Python 以外并发主题的通用理解的书籍。例如，Node.js 这样的框架和 Kotlin 这样的语言都有单线程并发模型和协程，所以在这里获得的知识在这些领域也很有帮助。我希望能让所有阅读这本书的开发者都能在他们的日常工作中找到这本书的有用之处——不仅是在 Python 领域，而且在并发编程的领域。

## 致谢

首先，我想感谢我的妻子凯西，她总是在我不确定某件事是否合理时为我校对，在整个过程中都给予了我极大的支持。排名第二的是我的狗杜格，它总是围绕在我身边，把球扔在我附近，提醒我停下来休息一下，去玩玩。

接下来，我想感谢我的编辑 Doug Rudder 和我的技术审稿人 Robert Wenner。你们的反馈对于帮助这本书按时完成并保持高质量至关重要，确保了我的代码和解释是合理且易于理解的。

致所有审稿人：Alexey Vyskubov、Andy Miles、Charles M. Shelton、Chris Viner、Christopher Kottmyer、Clifford Thurber、Dan Sheikh、David Cabrero、Didier Garcia、Dimitrios Kouzis-Loukas、Eli Mayost、Gary Bake、Gonzalo Gabriel Jiménez Fuentes、Gregory A. Lussier、James Liu、Jeremy Chen、Kent R. Spillner、Lakshmi Narayanan Narasimhan、Leonardo Taccari、Matthias Busch、Pavel Filatov、Phillip Sorensen、Richard Vaughan、Sanjeev Kilarapu、Simeon Leyzerzon、Simon Tschöke、Simone Sguazza、Sumit K. Singh、Viron Dadala、William Jamir Silva 和 Zoheb Ainapore，你们的建议帮助使这本书变得更好。

最后，我想感谢过去几年中无数的老师、同事和导师。我从你们那里学到了很多，也成长了很多。我们共同经历的这些经历给了我完成这项工作以及在我的职业生涯中取得成功的工具。没有你们，我今天就不会在这里。谢谢！

## 关于本书

*Python Concurrency with asyncio* 被编写来教你如何利用 Python 中的并发来提高应用程序的性能、吞吐量和响应速度。我们首先关注核心并发主题，解释 asyncio 的单线程并发模型是如何工作的，以及协程和 async/await 语法是如何工作的。然后，我们转向并发的实际应用，例如并发地执行多个网络请求或数据库查询，管理线程和进程，构建网络应用程序，以及处理同步问题。

## 谁应该阅读这本书？

这本书是为那些希望更好地理解和利用并发性的中级到高级开发者而写的。本书的一个目标是用简单、易于理解的语言解释复杂的并发主题。为此，不需要有并发性的先验经验，尽管当然有帮助。在这本书中，我们将涵盖广泛的应用，从基于 Web 的 API 到命令行应用程序，因此这本书应该适用于作为开发者需要解决的许多问题。

## 本书是如何组织的：一个路线图

本书分为 14 章，逐步介绍更高级的主题，这些主题建立在前面章节所学的基础上。

+   **第一章**专注于 Python 中的基本并发知识。我们学习什么是 CPU 密集型和 I/O 密集型工作，并介绍 asyncio 的单线程并发模型是如何工作的。

+   **第二章**专注于 asyncio 协程的基础以及如何使用 async/await 语法构建利用并发的应用程序。

+   **第三章**专注于非阻塞套接字和选择器的运作方式，以及如何使用 asyncio 构建一个回声服务器。

+   **第四章**专注于如何并发地发起多个 Web 请求。通过这样做，我们将更多地了解运行协程并发的核心 asyncio API。

+   **第五章**专注于如何使用连接池并发地执行多个数据库查询。我们还将学习在数据库上下文中异步上下文管理器和异步生成器。

+   **第六章**专注于多进程，特别是如何利用 asyncio 处理 CPU 密集型工作。我们将构建一个 map/reduce 应用程序来演示这一点。

+   **第七章**专注于多线程，特别是如何利用 asyncio 处理阻塞 I/O。这对于没有原生 asyncio 支持的库来说很有用，但仍然可以从并发中受益。

+   **第八章**专注于网络流和协议。我们将利用这些内容创建一个能够同时处理多个用户的聊天服务器和客户端。

+   **第九章**专注于由 asyncio 驱动的 Web 应用程序和 ASGI（异步服务器网关接口）。我们将探索几个 ASGI 框架，并讨论如何使用它们构建 Web API。我们还将探索 WebSocket。

+   **第十章**描述了如何使用基于 asyncio 的 Web API 构建一个假设的微服务架构。

+   **第十一章**专注于单线程并发同步问题以及如何解决这些问题。我们将深入研究锁、信号量、事件和条件。

+   **第十二章**专注于异步队列。我们将使用这些队列构建一个能够即时响应用户请求的 Web 应用程序，尽管后台正在进行耗时的工作。

+   **第十三章**专注于创建和管理子进程，展示如何从它们读取数据以及向它们写入数据。

+   **第十四章**专注于高级主题，例如强制事件循环迭代、上下文变量以及创建自己的事件循环。这些信息对于 asyncio API 设计者和对 asyncio 事件循环内部工作原理感兴趣的人来说将非常有用。

至少你应该阅读前四章，以全面了解 asyncio 的工作原理，如何构建你的第一个实际应用，以及如何使用核心 asyncio API 来并发运行协程（第四章中介绍）。在此之后，你可以根据自己的兴趣自由地在书中移动。

## 关于代码

本书包含许多代码示例，既有编号列表，也有内联代码。一些代码列表在相同章节的后续列表中作为导入重复使用，一些则在多个章节中重复使用。跨多个章节重复使用的代码将假设你已经创建了一个名为`util`的模块；你将在第二章中创建这个模块。对于每个单独的代码列表，我们将假设你已经为该章节创建了一个名为`chapter_{chapter_number}`的模块，然后将代码放入该模块中名为`listing_{chapter_number}_{listing_number}.py`的文件中。例如，第二章中编号为 2.2 的代码将在名为`chapter_2`的模块中的`listing_2_2.py`文件中。

书中多处会展示性能数据，例如程序完成所需时间或每秒完成的 Web 请求数量。本书中的代码示例是在 2019 年 MacBook Pro 上运行的，该电脑配备 2.4 GHz 8 核心 Intel Core i9 处理器和 32 GB 2667 MHz DDR4 RAM，使用千兆无线网络连接进行测试和基准测试。根据你运行的机器不同，这些数字会有所不同，加速或改进的因素也会不同。

可执行代码片段可以在本书的 liveBook（在线）版本中找到，网址为[`livebook.manning.com/book/python-concurrency-with-asyncio`](https://livebook.manning.com/book/python-concurrency-with-asyncio)。完整的源代码可以免费从 Manning 网站下载，网址为[`www.manning.com/books/python-concurrency-with-asyncio`](https://www.manning.com/books/python-concurrency-with-asyncio)，同时也在 GitHub 上提供，网址为[`github.com/concurrency-in-python-with-asyncio`](https://github.com/concurrency-in-python-with-asyncio)。

## liveBook 讨论论坛

购买《Python Concurrency with asyncio》包括免费访问 liveBook，曼宁的在线阅读平台。使用 liveBook 的独特讨论功能，您可以在全球范围内或针对特定章节或段落添加评论。为自己做笔记、提问和回答技术问题，以及从作者和其他用户那里获得帮助都非常简单。要访问论坛，请访问[`livebook.manning.com/#!/book/python-concurrency-with-asyncio/discussion`](https://livebook.manning.com/#!/book/python-concurrency-with-asyncio/discussion)。您还可以在[`livebook.manning.com/#!/discussion`](https://livebook.manning.com/#!/discussion)了解更多关于曼宁论坛和行为准则的信息。

曼宁对读者的承诺是提供一个平台，让读者之间以及读者与作者之间可以进行有意义的对话。这并不是对作者参与特定数量活动的承诺，作者对论坛的贡献仍然是自愿的（且未付费）。我们建议您尝试向作者提出一些挑战性的问题，以免他的兴趣转移！只要这本书还在印刷，论坛和先前讨论的存档将可通过出版社的网站访问。

## 关于作者

| ![Fowler](img/Fowler.png)  | 马修·福勒拥有近 20 年的软件工程经验，从软件架构师到工程总监的角色都有涉猎。他最初为科学应用编写软件，然后转向全栈网络开发和分布式系统，最终领导多个开发者和经理团队为拥有数千万用户的电子商务网站工作。他与妻子凯西住在马萨诸塞州的列克星敦。 |
| --- | --- |

## 关于封面插图

《Python Concurrency with asyncio》封面上的图像是“Paysanne du Marquisat de Bade”，或称巴登侯国的农妇，取自雅克·格拉塞·德·圣索沃尔于 1797 年出版的一本书。每一幅插图都是手工精心绘制和着色的。

在那些日子里，人们通过他们的服饰很容易就能识别出他们住在哪里，以及他们的职业或社会地位。曼宁通过基于几个世纪前丰富多样的地区文化的封面设计，庆祝计算机行业的创新精神和主动性，这些图片来自像这样的收藏。
