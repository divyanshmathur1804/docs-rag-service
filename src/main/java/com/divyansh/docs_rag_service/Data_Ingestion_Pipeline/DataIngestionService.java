package com.divyansh.docs_rag_service.Data_Ingestion_Pipeline;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.stereotype.Service;

@Service 
public class DataIngestionService {

    private final DataChunking dataChunking;
    private final VectorStore vectorStore;

    public DataIngestionService(DataChunking dataChunking, VectorStore vectorStore) {
        this.dataChunking = dataChunking;
        this.vectorStore = vectorStore;
    }

    public int storeDataAsVector() {
        List<Document> chunks = dataChunking.getChunkedData();
        List<Document> withIds = chunks.stream().map(this::withStableId).toList();
        vectorStore.add(withIds);
        return withIds.size();
    }

    private Document withStableId(Document chunk) {
        Object source = chunk.getMetadata().get("source");
        Object index = chunk.getMetadata().get("chunk_index");
        if (source == null || index == null) {
            throw new IllegalStateException("Chunk is missing source or chunk_index metadata");
        }
        String id = UUID.nameUUIDFromBytes((source + "#" + index).getBytes(StandardCharsets.UTF_8)).toString();
        return Document.builder()
                .id(id)
                .text(chunk.getText())
                .metadata(chunk.getMetadata())
                .build();
    }
}