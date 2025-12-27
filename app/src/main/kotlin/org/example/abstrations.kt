package org.example

import kotlinx.coroutines.flow.Flow

/**
 * EXTRACT: Contrato de origem dos dados (leitura)
 * Pode ser um arquivo CSV, uma consulta ao DB, uma fila, etc
 */
interface DataSource<T> {
    // retorna um fluxo assíncrono de itens
    fun fetchItems(): Flow<T>

    // hook pra limpeza
    suspend fun cleanUp()
}

/**
 * TRANSFORM: Contrato para transformação de dados.
 * Recebe um item de entrada (I) e retorna um item de saída (O) opcional.
 */
interface DataProcessor<I, O> {
    suspend fun transform(input: I): O?
}

/**
 * LOAD: Destino dos dados (Ex: Batch Insert no Banco)
 * Recebe uma LISTA para otimizar a escrita (Bulk Insert)
 */
interface DataSink<O> {
    suspend fun writeBatch(items: List<O>)
}

/**
 * Contrato de destino/processamento para cada item (escrita)
 */
interface ItemProcessor<T> {
    suspend fun process(item: T)
}