//package org.example
//
//import io.ktor.http.HttpStatusCode
//import io.ktor.http.content.PartData
//import io.ktor.http.content.forEachPart
//import io.ktor.http.content.streamProvider
//import io.ktor.serialization.kotlinx.json.*
//import io.ktor.server.application.*
//import io.ktor.server.engine.*
//import io.ktor.server.netty.*
//import io.ktor.server.plugins.contentnegotiation.*
//import io.ktor.server.request.receiveMultipart
//import io.ktor.server.response.respond
//import io.ktor.server.routing.get
//import io.ktor.server.routing.post
//import io.ktor.server.routing.routing
//import io.ktor.utils.io.copyTo
//import io.ktor.utils.io.jvm.javaio.copyTo
//import kotlinx.coroutines.*
//import kotlinx.coroutines.channels.Channel
//import kotlinx.serialization.Serializable
//import kotlinx.serialization.json.Json
//import java.io.File
//import java.util.*
//import java.util.concurrent.ConcurrentHashMap
//import java.util.concurrent.atomic.AtomicInteger
//
//@Serializable
//data class Person2(
//    val id: Long,
//    val fistName: String,
//    val lastName: String,
//    val gender: String,
//    val email: String
//)
//
//enum class JobState { QUEUED, RUNNING, COMPLETED, FAILED }
//
//@Serializable
//data class JobStatusResponse(
//    val id: String,
//    val state: JobState,
//    val processedCount: Int,
//    val errorCount: Int,
//    val errorMessage: String? = null,
//    val durationMs: Long? = null
//)
//
//object ProcessingService {
//    // Escopo customizado para sobreviver à requisição HTTP
//    // SupervisorJob garante que se um job falhar, não derrube o servidor inteiro
//    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
//
//    // Armazenamento em memória (Em produção, substitua por Redis/DB)
//    private val jobs = ConcurrentHashMap<String, JobContext>()
//
//    data class JobContext(
//        val id: String,
//        var state: JobState = JobState.QUEUED,
//        val processedCount: AtomicInteger = AtomicInteger(0),
//        val errorCount: AtomicInteger = AtomicInteger(0),
//        var errorMessage: String? = null,
//        val startTime: Long = System.currentTimeMillis(),
//        var endTime: Long? = null
//    )
//
//    // Inicia o processamento
//    fun submitJob(tempFile: File): String {
//        val id = UUID.randomUUID().toString()
//        val context = JobContext(id = id)
//        jobs[id] = context
//
//        // Lança a coroutine "Fire and Forget"
//        scope.launch {
//            processFile(context, tempFile)
//        }
//
//        return id
//    }
//
//    fun getStatus(id: String): JobStatusResponse? {
//        val context = jobs[id] ?: return null
//        return JobStatusResponse(
//            id = context.id,
//            state = context.state,
//            processedCount = context.processedCount.get(),
//            errorCount = context.errorCount.get(),
//            errorMessage = context.errorMessage,
//            durationMs = if (context.endTime != null) context.endTime!! - context.startTime
//            else System.currentTimeMillis() - context.startTime
//        )
//    }
//
//    // Lógica pesada (Producer-Consumer)
//    private suspend fun processFile(context: JobContext, file: File) {
//        context.state = JobState.RUNNING
//
//        try {
//            // Configuração do Pipeline
//            val channel = Channel<Person2>(capacity = 500)
//            val workers = 50
//
//            coroutineScope {
//                // 1. WORKERS (Consumidores)
//                val consumers = List(workers) {
//                    launch(Dispatchers.Default) {
//                        for (record in channel) {
//                            try {
//                                processSingleRecord(record) // Simula trabalho
//                                context.processedCount.incrementAndGet()
//                            } catch (e: Exception) {
//                                context.errorCount.incrementAndGet()
//                            }
//                        }
//                    }
//                }
//
//                // 2. PRODUCER (Leitor de arquivo)
//                launch(Dispatchers.IO) {
//                    file.useLines { lines -> // useLines fecha o arquivo automaticamente
//                        lines.drop(1) // Pular cabeçalho
//                            .filter { it.isNotBlank() }
//                            .forEach { line ->
//                                val record = parseLine(line)
//                                if (record != null) {
//                                    channel.send(record)
//                                } else {
//                                    context.errorCount.incrementAndGet()
//                                }
//                            }
//                    }
//                    channel.close() // Avisa workers que acabou
//                }
//            } // Espera todos terminarem aqui (join implícito do coroutineScope)
//
//            context.state = JobState.COMPLETED
//
//        } catch (e: Exception) {
//            context.state = JobState.FAILED
//            context.errorMessage = e.message
//            e.printStackTrace()
//        } finally {
//            context.endTime = System.currentTimeMillis()
//            // Limpeza: Deleta o arquivo temporário
//            if (file.exists()) file.delete()
//        }
//    }
//
//    // Simulação de parser simples (Substituir por biblioteca CSV se houver aspas complexas)
//    fun parseLine(line: String): Person2? {
//        val parts = line.split(",")
//        return if (parts.size >= 5) {
//            Person2(
//                id = parts[0].trim().toLong(),
//                fistName = parts[1].trim(),
//                lastName = parts[2].trim(),
//                gender = parts[3].trim(),
//                email = parts[4].trim()
//            )
//        } else null
//    }
//
//    private suspend fun processSingleRecord(record: Person2) {
//        // Simulação de delay (ex: insert no DB)
//        delay(5)
//        // println("Processado: ${record.id}")
//        println(record)
//    }
//
//}
//
//fun main() {
//    embeddedServer(Netty, port = 8080) {
//        install(ContentNegotiation) {
//            json(Json { prettyPrint = true })
//        }
//        configureRouting2()
//    }.start(wait = true)
//}
//
//fun Application.configureRouting2() {
//    routing {
//        post("/upload-csv") {
//            var tempFile: File? = null
//
//            try {
//                val multipart = call.receiveMultipart()
//
//                multipart.forEachPart { part ->
//                    if (part is PartData.FileItem) {
//                        // Cria arquivo temporário
//                        val ext = File(part.originalFileName ?: "file.csv").extension
//                        tempFile = File.createTempFile("upload-", ".$ext")
//
//                        // Streaming do Network -> Disk (Sem carregar tudo na RAM)
//                        part.provider().copyTo(tempFile!!.outputStream())
//                    }
//                    part.dispose()
//                }
//
//                if (tempFile != null) {
//                    // Delega para o Service e retorna imediatamente
//                    val jobId = ProcessingService.submitJob(tempFile)
//
//                    call.respond(
//                        HttpStatusCode.Accepted, mapOf(
//                            "message" to "Arquivo recebido. Processamento iniciado.",
//                            "jobId" to jobId,
//                            "statusUrl" to "/status/$jobId"
//                        )
//                    )
//                } else {
//                    call.respond(HttpStatusCode.BadRequest, "Arquivo não encontrado no multipart")
//                }
//
//            } catch (e: Exception) {
//                tempFile?.delete() // Limpa se der erro no upload
//                call.respond(HttpStatusCode.InternalServerError, "Erro no upload: ${e.message}")
//            }
//        }
//
//        // Endpoint 2: Polling de Status
//        get("/status/{id}") {
//            val id = call.parameters["id"]
//            if (id == null) {
//                call.respond(HttpStatusCode.BadRequest)
//                return@get
//            }
//
//            val status = ProcessingService.getStatus(id)
//            if (status != null) {
//                call.respond(status)
//            } else {
//                call.respond(HttpStatusCode.NotFound, "Job não encontrado")
//            }
//        }
//    }
//}
