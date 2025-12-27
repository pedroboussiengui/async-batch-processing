package org.example

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

enum class JobState { QUEUED, RUNNING, COMPLETED, FAILED }

object JobDispatcher {
    private val scope = CoroutineScope(Dispatchers.Default + SupervisorJob())
    private val jobs = ConcurrentHashMap<String, JobContext<*, *>>()

    // Contexto interno do Job
    private data class JobContext<I, O>(
        val id: String,
        var state: JobState = JobState.QUEUED,
        val processedCount: AtomicInteger = AtomicInteger(0),
        val writtenCount: AtomicInteger = AtomicInteger(0),
        val errorCount: AtomicInteger = AtomicInteger(0),
        var errorMessage: String? = null,
        val startTime: Long = System.currentTimeMillis(),
        var endTime: Long? = null
    )

    /**
     * Método genérico para submeter qualquer trabalho.
     * @param source A origem dos dados (CSV, DB, etc)
     * @param processor O que fazer com os dados
     */
    fun <I, O> submit(
        source: DataSource<I>,
        processor: DataProcessor<I, O>,
        sink: DataSink<O>,
        batchSize: Int = 100
    ): String {
        val id = UUID.randomUUID().toString()
        val context = JobContext<I, O>(id = id)
        jobs[id] = context
        scope.launch {
            executeJob(context, source, processor, sink, batchSize)
        }
        return id
    }

    fun getStatus(id: String): JobStatusResponse? {
        val context = jobs[id] ?: return null
        return JobStatusResponse(
            id = context.id,
            state = context.state,
            processedCount = context.processedCount.get(),
            errorCount = context.errorCount.get(),
            errorMessage = context.errorMessage,
            durationMs = if (context.endTime != null) context.endTime!! - context.startTime
            else System.currentTimeMillis() - context.startTime
        )
    }

    private suspend fun <I, O> executeJob(
        ctx: JobContext<I, O>,
        source: DataSource<I>,
        processor: DataProcessor<I, O>,
        sink: DataSink<O>,
        batchSize: Int
    ) {
        ctx.state = JobState.RUNNING

        // Canal A: Source -> Processor
        val inputChannel = Channel<I>(capacity = 200)
        // Canal B: Processor -> Sink
        val outputChannel = Channel<O>(capacity = 200)

        try {
            coroutineScope {
                // ESTÁGIO 1: READER (Producer)
                launch(Dispatchers.IO) {
                    try {
                        source.fetchItems().collect { inputChannel.send(it) }
                    } catch (e: Exception) {
                        println("Erro na leitura: ${e.message}")
                        throw e
                    } finally {
                        inputChannel.close()
                    }
                }
                // ESTÁGIO 2: TRANSFORMERS (Parallel Workers)
                // Alta concorrência para processamento CPU-heavy
                val transformerCount = 20
                val transformers = List(transformerCount) {
                    launch(Dispatchers.Default) {
                        for (msg in inputChannel) {
                            try {
                                val result = processor.transform(msg)
                                if (result != null) {
                                    outputChannel.send(result)
                                    ctx.processedCount.incrementAndGet()
                                }
                            } catch (e: Exception) {
                                ctx.errorCount.incrementAndGet()
                                // ‘Log’ de erro de transformação
                            }
                        }
                    }
                }
                // ESTÁGIO 3: WRITERS (Batch Consumers)
                // Menor concorrência para não saturar Banco/API (IO bound)
                val writerCount = 4
                launch(Dispatchers.IO) {
                    // Monitoramos quando os transformers acabarem para fechar o canal de saida
                    transformers.joinAll()
                    outputChannel.close()
                }
                val writers = List(writerCount) {
                    launch(Dispatchers.IO) {
                        val batch = ArrayList<O>(100)
                        // Função auxiliar para descarregar o batch
                        suspend fun flush() {
                            if (batch.isNotEmpty()) {
                                try {
                                    sink.writeBatch(batch.toList())
                                    ctx.writtenCount.addAndGet(batch.size)
                                } catch (e: Exception) {
                                    ctx.errorCount.addAndGet(batch.size)
                                    println("Erro na escrita do batch: ${e.message}")
                                }
                                batch.clear()
                            }
                        }

                        for (item in outputChannel) {
                            batch.add(item)
                            if (batch.size >= batchSize) { // Tamanho do Batch
                                flush()
                            }
                        }
                        // Escreve o restante (sobras) ao finalizar o canal
                        flush()
                    }
                }
                // Aguarda apenas os writers terminarem (pois eles dependem dos outros)
                writers.joinAll()
            }
            ctx.state = JobState.COMPLETED
        } catch (e: Exception) {
            ctx.state = JobState.FAILED
            ctx.errorMessage = e.message
            e.printStackTrace()
        } finally {
            ctx.endTime = System.currentTimeMillis()
            source.cleanUp()
        }
    }

//    private suspend fun <T> executeJob(
//        context: JobContext<T>,
//        source: DataSource<T>,
//        processor: ItemProcessor<T>
//    ) {
//        context.state = JobState.RUNNING
//        val concurrency = 50
//        val channel = Channel<T>(capacity = 500)
//
//        try {
//            coroutineScope {
//                // 1. Workers (Consumidores)
//                val workers = List(concurrency) {
//                    launch {
//                        for (item in channel) {
//                            try {
//                                processor.process(item)
//                                context.processedCount.incrementAndGet()
//                            } catch (e: Exception) {
//                                context.errorCount.incrementAndGet()
//                                // Opcional: Logar erro específico
//                            }
//                        }
//                    }
//                }
//                // 2. Produtor (Fonte de dados)
//                launch {
//                    try {
//                        source.fetchItems().collect { item ->
//                            channel.send(item) // Suspende se buffer cheio
//                        }
//                    } catch (e: Exception) {
//                        throw e // Repassa erro de leitura
//                    } finally {
//                        channel.close() // Avisa workers que acabou
//                    }
//                }
//            } // join implicito
//            context.state = JobState.COMPLETED
//        } catch (e: Exception) {
//            context.state = JobState.FAILED
//            context.errorMessage = e.message
//            e.printStackTrace()
//        } finally {
//            context.endTime = System.currentTimeMillis()
//            // Importante: Cleanup da fonte (ex: deletar arquivo)
//            source.cleanUp()
//        }
//    }
}