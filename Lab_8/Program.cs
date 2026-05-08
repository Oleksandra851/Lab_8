using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Dataflow;
using System.Text;

namespace Lab8_DataFlow
{
    public record MatrixTask(int RowIndex, int ColIndex, double[] Row, double[] Col);

    public record ResultElement(int Row, int Col, double Value);

    class Program
    {
        static async Task Main(string[] args)
        {
            // Налаштування кодування для коректного відображення української мови
            Console.OutputEncoding = Encoding.UTF8;
            Console.InputEncoding = Encoding.UTF8;

            Console.WriteLine("=== Лабораторна робота №8: Множення матриць через Data Flow ===");

            int rowsA, colsA, colsB;

            // Введення параметрів
            while (true)
            {
                Console.WriteLine("\nВведіть розмірності матриць (три числа через пробіл, напр. 1000 100 7000):");
                string input = Console.ReadLine();
                string[] parts = input?.Split(new[] { ' ' }, StringSplitOptions.RemoveEmptyEntries);

                if (parts != null && parts.Length >= 3 &&
                    int.TryParse(parts[0], out rowsA) &&
                    int.TryParse(parts[1], out colsA) &&
                    int.TryParse(parts[2], out colsB))
                {
                    break;
                }
                Console.WriteLine("Помилка! Введіть саме ТРИ цілих числа через пробіл (Рядки_A Стовпці_A Стовпці_B).");
            }

            Console.WriteLine($"\nГенерація матриць {rowsA}x{colsA} та {colsA}x{colsB}...");
            double[][] matrixA = GenerateMatrix(rowsA, colsA);
            double[][] matrixB = GenerateMatrix(colsA, colsB);
            double[,] resultMatrix = new double[rowsA, colsB];

            using var cts = new CancellationTokenSource();

            // Потік для відстеження запиту на зупинку
            _ = Task.Run(() =>
            {
                Console.WriteLine("Натисніть 'Q' для термінової зупинки обчислень...");
                while (true)
                {
                    if (Console.KeyAvailable && Console.ReadKey(true).Key == ConsoleKey.Q)
                    {
                        cts.Cancel();
                        Console.WriteLine("\n--- Користувач перервав виконання. Спроба зупинки... ---");
                        break;
                    }
                }
            });

            try
            {
                Stopwatch sw = Stopwatch.StartNew();

                // Запуск Data Flow
                await MultiplyMatricesDataFlow(matrixA, matrixB, resultMatrix, cts.Token);

                sw.Stop();

                Console.WriteLine("\n[Успіх] Обчислення завершено!");
                Console.WriteLine($"Час виконання: {sw.Elapsed.TotalSeconds:F2} сек.");
                Console.WriteLine($"Перевірочний елемент [0,0]: {resultMatrix[0, 0]:F4}");
            }
            catch (OperationCanceledException)
            {
                Console.WriteLine("\n[Зупинено] Обчислення були скасовані користувачем.");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\n[Помилка] Виникла критична помилка: {ex.Message}");
            }

            Console.WriteLine("\nНатисніть будь-яку клавішу для виходу...");
            Console.ReadKey();
        }

        static async Task MultiplyMatricesDataFlow(double[][] A, double[][] B, double[,] result, CancellationToken token)
        {
            int rowsA = A.Length;
            int colsA = A[0].Length;
            int colsB = B[0].Length;

            // Підготовка стовпців матриці B для швидкого доступу (Data Flow працює з векторами)
            double[][] columnsB = new double[colsB][];
            for (int j = 0; j < colsB; j++)
            {
                columnsB[j] = new double[colsA];
                for (int i = 0; i < colsA; i++) columnsB[j][i] = B[i][j];
            }

            // БЛОК 1: Обчислення 
            var computeBlock = new TransformBlock<MatrixTask, ResultElement>(task =>
            {
                double sum = 0;
                for (int i = 0; i < task.Row.Length; i++)
                {
                    sum += task.Row[i] * task.Col[i];
                }
                return new ResultElement(task.RowIndex, task.ColIndex, sum);
            }, new ExecutionDataflowBlockOptions
            {
                MaxDegreeOfParallelism = Environment.ProcessorCount, 
                CancellationToken = token
            });

            // БЛОК 2: Запис у результуючу матрицю
            var writeBlock = new ActionBlock<ResultElement>(res =>
            {
                result[res.Row, res.Col] = res.Value;
            }, new ExecutionDataflowBlockOptions
            {
                CancellationToken = token
            });

            // Зв`язування блоків (результат першого йде на вхід другому)
            computeBlock.LinkTo(writeBlock, new DataflowLinkOptions { PropagateCompletion = true });

            // Подача даних 
            for (int i = 0; i < rowsA; i++)
            {
                for (int j = 0; j < colsB; j++)
                {
                    if (token.IsCancellationRequested)
                        throw new OperationCanceledException(token);

                    await computeBlock.SendAsync(new MatrixTask(i, j, A[i], columnsB[j]), token);
                }
            }

            // Повідомляємо, що даних більше не буде
            computeBlock.Complete();

            // Чекаємо завершення останнього блоку запису
            await writeBlock.Completion;
        }

        // Метод для матриці за заданою кількістю рядків та стовпців
        static double[][] GenerateMatrix(int rows, int cols)
        {
            Random rnd = new Random();
            double[][] matrix = new double[rows][];
            for (int i = 0; i < rows; i++)
            {
                matrix[i] = new double[cols];
                for (int j = 0; j < cols; j++)
                    matrix[i][j] = rnd.NextDouble() * 100;
            }
            return matrix;
        }
    }
}