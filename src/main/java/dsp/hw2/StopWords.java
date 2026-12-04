package dsp.hw2;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

//will load the stopword.txt list and check whether a trigram contains any stop word.
public class StopWords {

    private final Set<String> words = new HashSet<>();

    private StopWords() {
    }

    public static StopWords load(Configuration conf, String filePath) throws IOException {
        StopWords stopWords = new StopWords();
        Path path = new Path(filePath);
        FileSystem fileSystem = path.getFileSystem(conf);

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(fileSystem.open(path), StandardCharsets.UTF_8))) {
            String line;

            while ((line = reader.readLine()) != null) {
                int commentStart = line.indexOf('#');
                if (commentStart >= 0) {
                    line = line.substring(0, commentStart);
                }

                for (String word : line.trim().split("\\s+")) {
                    if (!word.isEmpty()) {
                        stopWords.words.add(word.toLowerCase(Locale.ROOT));
                    }
                }
            }
        }

        return stopWords;
    }

    public boolean containsAny(NgramRecord record) {
        return words.contains(record.w1.toLowerCase(Locale.ROOT))
                || words.contains(record.w2.toLowerCase(Locale.ROOT))
                || words.contains(record.w3.toLowerCase(Locale.ROOT));
    }
}
