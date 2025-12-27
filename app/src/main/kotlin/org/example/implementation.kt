package org.example

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.flowOn
import java.io.File

// --- Implementação de Leitura de CSV ---
class CsvFileDataSource(private val file: File) : DataSource<Person> {

    override fun fetchItems(): Flow<Person> = flow {
        file.useLines { lines ->
            lines.drop(1) // Pular cabeçalho
                .filter { it.isNotBlank() }
                .forEach { line ->
                    val person = parseLine(line)
                    if (person != null) emit(person)
                    // Se parser falhar, poderia lançar erro ou logar,
                    else println("erro ao fazer parse de: $line")
                }
        }
    }.flowOn(Dispatchers.IO) // Garante que a leitura do arquivo ocorra na thread de IO

    override suspend fun cleanUp() {
        if (file.exists()) {
            file.delete()
            println("Arquivo temporário removido: ${file.absolutePath}")
        }
    }
}

class DoNothingPersonProcessor: DataProcessor<Person, Person> {
    override suspend fun transform(input: Person): Person? {
        return input
    }
}

class DoNothingWithDelayPersonProcessor(val timeInMs: Long): DataProcessor<Person, Person> {
    override suspend fun transform(input: Person): Person? {
        delay(timeInMs)
        return input
    }
}

// --- Implementação de Transformação ---
class UppercasePersonProcessor : DataProcessor<Person, Person> {
    // do nothing
    override suspend fun transform(input: Person): Person? {
        return input.copy(fistName = input.fistName.uppercase(), email = input.email.uppercase())
    }
}

class UniqueEmailPersonProcessor(private val repository: PersonRepository): DataProcessor<Person, Person> {
    override suspend fun transform(input: Person): Person? {
        return if (!repository.existsByEmail(input.email)) {
            input
        } else {
            println("Pessoa com email duplicado ignorada: ${input.email}")
            null
        }
    }
}

// --- Implementação de Escrita (Console) ---
class ConsoleDataSink : DataSink<Person> {
    override suspend fun writeBatch(items: List<Person>) {
        println("Escrevendo lote de ${items.size}")
    }
}

class DatabasePersonSink(private val repository: PersonRepository): DataSink<Person> {
    override suspend fun writeBatch(items: List<Person>) {
        repository.insertMany(items)
    }
}

//// --- Implementação de Processamento (Console) ---
//class ConsoleItemProcessor : ItemProcessor<Person> {
//    override suspend fun process(item: Person) {
//        // Simula latência
//        delay(5)
//        println("Processando: $item")
//    }
//}
//
//class SQLiteItemProcessor(private val repository: PersonRepository) : ItemProcessor<Person> {
//    override suspend fun process(item: Person) {
//        repository.insert(item)
//    }
//}