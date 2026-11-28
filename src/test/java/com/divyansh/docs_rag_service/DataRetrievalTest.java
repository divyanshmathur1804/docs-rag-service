package com.divyansh.docs_rag_service;


import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.ai.document.Document;
import org.springframework.ai.reader.TextReader;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;


public class DataRetrievalTest {

    @Test 
    public void RetrieveData(){
        Resource resource = new FileSystemResource("corpus/kafka-intro.md");
        TextReader reader = new TextReader(resource);
        List<Document> docs = reader.get();  
        System.out.println(docs);  
    }
}
