import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Q2AcessosPorIp {

    public static class IpMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
        private final Text ipKey = new Text();
        private static final LongWritable UM = new LongWritable(1);

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String linha = value.toString().trim();
            if (linha.isEmpty() || linha.startsWith("timestamp,")) {
                return;
            }
            String[] campos = linha.split(",");
            if (campos.length >= 2) {
                ipKey.set(campos[1].trim());
                context.write(ipKey, UM);
            }
        }
    }

    public static class SomaReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
        private final LongWritable resultado = new LongWritable();

        @Override
        protected void reduce(Text key, Iterable<LongWritable> values, Context context) throws IOException, InterruptedException {
            long soma = 0;
            for (LongWritable val : values) {
                soma += val.get();
            }
            resultado.set(soma);
            context.write(key, resultado);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Uso: Q2AcessosPorIp <entrada_hdfs> <saida_hdfs>");
            System.exit(2);
        }
        Configuration conf = new Configuration();
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        Job job = Job.getInstance(conf, "Q2 - Acessos por IP");
        job.setJarByClass(Q2AcessosPorIp.class);
        job.setMapperClass(IpMapper.class);
        job.setCombinerClass(SomaReducer.class);
        job.setReducerClass(SomaReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}