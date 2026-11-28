package com.divyansh.docs_rag_service.Data_Ingestion_Pipeline;

import java.util.List;

import org.springframework.ai.document.Document;
import org.springframework.ai.reader.TextReader;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Component;

@Component
public class DataRetrieval {

    public List<Document> getDocs(){
        Resource resource = new FileSystemResource("corpus/kafka-intro.md");
        TextReader reader = new TextReader(resource);
        return reader.get();
    }
}
