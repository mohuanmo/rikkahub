package me.rerere.rikkahub.data.sync.p2p

import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit

/**
 * 受控并发 map：把互不依赖的同步任务分散到 IO 线程池，但并发数有上限。
 *
 * 为什么不用无限制 async：
 * - 双设备都是手机，几十路并发 HTTP + AES 解密会把内存和电量打爆；
 * - 并发越高越容易触发对端 Ktor/Room 竞争，反而造成超时重连。
 *
 * 为什么不会死锁：
 * - Semaphore 只在单个任务内部持有，任务之间没有嵌套获取；
 * - 任一任务失败时 coroutineScope 取消兄弟任务，withPermit 在 finally 释放许可。
 */
internal suspend fun <T, R> Iterable<T>.mapLimited(
    concurrency: Int,
    transform: suspend (T) -> R,
): List<R> = coroutineScope {
    val safeConcurrency = concurrency.coerceAtLeast(1)
    val semaphore = Semaphore(safeConcurrency)
    toList().map { item ->
        async(Dispatchers.IO) {
            semaphore.withPermit {
                transform(item)
            }
        }
    }.awaitAll()
}
