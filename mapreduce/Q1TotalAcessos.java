import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Q1TotalAcessos {

    public static class TotalMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private static final Text CHAVE_UNICA = new Text("total");
        private static final LongWritable UM = new LongWritable(1);

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String linha = value.toString().trim();
            if (linha.isEmpty() || linha.startsWith("timestamp,")) {
                return;
            }
            context.write(CHAVE_UNICA, UM);
        }
    }

    public static class TotalReducer extends Reducer<Text, LongWritable, NullWritable, LongWritable> {
        private final LongWritable resultado = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context) throws IOException, InterruptedException {
            long soma = 0;
            for (LongWritable val : values) {
                soma += val.get();
            }
            resultado.set(soma);
            context.write(NullWritable.get(), resultado);
        }
    }

    public static class TotalCombiner extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable parcial = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context) throws IOException, InterruptedException {
            long soma = 0;
            for (LongWritable val : values) {
                soma += val.get();
            }
            parcial.set(soma);
            context.write(key, parcial);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Uso: Q1TotalAcessos <entrada_hdfs> <saida_hdfs>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Q1 - Total de Acessos");
        job.setJarByClass(Q1TotalAcessos.class);
        job.setMapperClass(TotalMapper.class);
        job.setCombinerClass(TotalCombiner.class);
        job.setReducerClass(TotalReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongWritable.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}