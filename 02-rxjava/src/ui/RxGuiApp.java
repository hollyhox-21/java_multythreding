package ui;

import rx.Disposable;
import rx.Observable;
import rx.Observer;
import rx.Scheduler;
import rx.Schedulers;

import javax.swing.BorderFactory;
import javax.swing.Box;
import javax.swing.BoxLayout;
import javax.swing.DefaultListCellRenderer;
import javax.swing.DefaultListModel;
import javax.swing.JButton;
import javax.swing.JCheckBox;
import javax.swing.JComboBox;
import javax.swing.JComponent;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JList;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JScrollPane;
import javax.swing.JSpinner;
import javax.swing.JTable;
import javax.swing.SpinnerNumberModel;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import javax.swing.ToolTipManager;
import javax.swing.UIManager;
import javax.swing.border.TitledBorder;
import javax.swing.table.DefaultTableCellRenderer;
import javax.swing.table.DefaultTableModel;
import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GridLayout;
import java.awt.Insets;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class RxGuiApp {

    private volatile Disposable subscription;
    private volatile String status = "—";
    private final AtomicInteger runId = new AtomicInteger(0);

    private final JSpinner startSpin = intSpinner(1, -1000, 1000);
    private final JSpinner countSpin = intSpinner(10, 1, 5000);
    private final JSpinner delaySpin = intSpinner(200, 0, 5000);

    private final JCheckBox mapChk = new JCheckBox("map: x ×", true);
    private final JSpinner mapFactor = intSpinner(2, -100, 100);
    private final JCheckBox filterChk = new JCheckBox("filter: x % ", true);
    private final JSpinner filterMod = intSpinner(2, 1, 100);
    private final JLabel filterTail = new JLabel(" == 0");
    private final JCheckBox flatMapChk = new JCheckBox("flatMap: x → range(x, ", false);
    private final JSpinner flatMapK = intSpinner(2, 1, 50);
    private final JLabel flatMapTail = new JLabel(")");
    private final JCheckBox errorChk = new JCheckBox("бросить ошибку на 3-м элементе", false);

    private final JComboBox<String> subscribeOnBox =
            new JComboBox<>(new String[]{"—", "io", "computation", "single"});
    private final JComboBox<String> observeOnBox =
            new JComboBox<>(new String[]{"—", "io", "computation", "single"});

    private final JButton runBtn = new JButton("▶ Запустить");
    private final JButton disposeBtn = new JButton("✖ Dispose");

    private final DefaultTableModel tableModel = new DefaultTableModel(
            new Object[]{"#", "время", "событие", "значение", "поток"}, 0) {
        @Override
        public boolean isCellEditable(int r, int c) {
            return false;
        }
    };
    private final JTable table = new JTable(tableModel);
    private final ConcurrentLinkedQueue<Object[]> rowBuffer = new ConcurrentLinkedQueue<>();
    private final JLabel statusLbl = bold(new JLabel("—"));
    private final JLabel countsLbl = new JLabel("NEXT: 0");
    private final Map<String, Color> threadColors = new LinkedHashMap<>();
    private final Map<String, Integer> threadCounts = new LinkedHashMap<>();
    private final DefaultListModel<String> threadsModel = new DefaultListModel<>();
    private final JList<String> threadsList = new JList<>(threadsModel);
    private final AtomicInteger nextSeq = new AtomicInteger(0);
    private int nextCount = 0;

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final Color[] PALETTE = {
            new Color(0x1B7F2E), new Color(0x1A5FB4), new Color(0xB8860B),
            new Color(0x9C27B0), new Color(0x00838F), new Color(0xC62828),
    };

    public static void main(String[] args) {
        try {
            UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName());
        } catch (Exception ignored) {

        }
        SwingUtilities.invokeLater(() -> new RxGuiApp().createAndShow());
    }

    private void createAndShow() {
        ToolTipManager.sharedInstance().setInitialDelay(250);
        ToolTipManager.sharedInstance().setDismissDelay(20_000);

        JFrame frame = new JFrame("Мини-RxJava — интерактивный конвейер");
        frame.setDefaultCloseOperation(JFrame.EXIT_ON_CLOSE);
        frame.setLayout(new BorderLayout(8, 8));
        frame.add(buildLeft(), BorderLayout.WEST);
        frame.add(buildCenter(), BorderLayout.CENTER);

        runBtn.addActionListener(e -> run());
        disposeBtn.addActionListener(e -> {
            Disposable d = subscription;
            if (d != null) {
                d.dispose();
                status = "DISPOSED";
            }
        });

        new Timer(120, e -> refresh()).start();

        frame.addWindowListener(new java.awt.event.WindowAdapter() {
            @Override
            public void windowClosing(java.awt.event.WindowEvent e) {
                Disposable d = subscription;
                if (d != null) {
                    d.dispose();
                }
            }
        });

        frame.setMinimumSize(new Dimension(1040, 620));
        frame.pack();
        frame.setLocationRelativeTo(null);
        frame.setVisible(true);
    }

    private JComponent buildLeft() {
        JPanel left = new JPanel();
        left.setLayout(new BoxLayout(left, BoxLayout.Y_AXIS));
        left.setBorder(BorderFactory.createEmptyBorder(8, 8, 8, 8));
        left.add(buildSourcePanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildOperatorsPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildSchedulersPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildControlPanel());
        left.add(Box.createVerticalStrut(8));
        left.add(buildThreadsPanel());
        left.add(Box.createVerticalGlue());
        return left;
    }

    private JComponent buildSourcePanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 2, 6, 4)), "Источник");
        p.add(labelWithInfo("range: start", TIP_SOURCE));
        p.add(startSpin);
        p.add(new JLabel("count (сколько)"));
        p.add(countSpin);
        p.add(labelWithInfo("задержка между эл., мс", TIP_DELAY));
        p.add(delaySpin);
        cap(p);
        return p;
    }

    private JComponent buildOperatorsPanel() {
        JPanel p = titled(new JPanel(), "Операторы");
        p.setLayout(new BoxLayout(p, BoxLayout.Y_AXIS));
        p.add(row(mapChk, mapFactor, infoButton(TIP_MAP)));
        p.add(row(filterChk, filterMod, filterTail, infoButton(TIP_FILTER)));
        p.add(row(flatMapChk, flatMapK, flatMapTail, infoButton(TIP_FLATMAP)));
        p.add(row(errorChk, infoButton(TIP_ERROR)));
        cap(p);
        return p;
    }

    private JComponent buildSchedulersPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 2, 6, 4)), "Schedulers");
        p.add(labelWithInfo("subscribeOn", TIP_SUBSCRIBE_ON));
        p.add(subscribeOnBox);
        p.add(labelWithInfo("observeOn", TIP_OBSERVE_ON));
        p.add(observeOnBox);
        subscribeOnBox.setSelectedItem("io");
        cap(p);
        return p;
    }

    private JComponent buildControlPanel() {
        JPanel p = titled(new JPanel(new GridLayout(0, 1, 6, 6)), "Управление");
        p.add(row(runBtn, disposeBtn));
        JPanel metrics = new JPanel(new GridLayout(0, 1, 2, 2));
        metrics.add(rowLeft(new JLabel("Статус:"), statusLbl));
        metrics.add(countsLbl);
        p.add(metrics);
        cap(p);
        return p;
    }

    private JComponent buildThreadsPanel() {
        threadsList.setCellRenderer(new ThreadCellRenderer());
        threadsList.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        JScrollPane sp = new JScrollPane(threadsList);
        sp.setBorder(new TitledBorder("Потоки (поток → число событий)"));
        sp.setPreferredSize(new Dimension(260, 150));
        sp.setMaximumSize(new Dimension(Integer.MAX_VALUE, 170));
        sp.setAlignmentX(Component.LEFT_ALIGNMENT);
        return sp;
    }

    private JComponent buildCenter() {
        table.setFont(new Font(Font.MONOSPACED, Font.PLAIN, 12));
        table.setRowHeight(20);
        table.getColumnModel().getColumn(0).setMaxWidth(50);
        table.getColumnModel().getColumn(1).setMaxWidth(110);
        table.getColumnModel().getColumn(2).setMaxWidth(90);
        table.setDefaultRenderer(Object.class, new EventRenderer());

        JScrollPane scroll = new JScrollPane(table);
        scroll.setBorder(new TitledBorder("Поток событий (значение + поток выполнения)"));
        scroll.setPreferredSize(new Dimension(720, 600));
        return scroll;
    }

    private void run() {

        Disposable prev = subscription;
        if (prev != null) {
            prev.dispose();
        }
        tableModel.setRowCount(0);
        rowBuffer.clear();
        nextSeq.set(0);
        nextCount = 0;
        threadColors.clear();
        threadCounts.clear();
        threadsModel.clear();
        status = "RUNNING";

        final int myRun = runId.incrementAndGet();

        int start = intVal(startSpin);
        int count = intVal(countSpin);
        int delay = intVal(delaySpin);
        boolean doMap = mapChk.isSelected();
        int factor = intVal(mapFactor);
        boolean doFilter = filterChk.isSelected();
        int mod = intVal(filterMod);
        boolean doFlatMap = flatMapChk.isSelected();
        int k = intVal(flatMapK);
        boolean doError = errorChk.isSelected();
        Scheduler subOn = scheduler((String) subscribeOnBox.getSelectedItem());
        Scheduler obsOn = scheduler((String) observeOnBox.getSelectedItem());

        Observable<Integer> o = Observable.create(emitter -> {
            for (int i = 0; i < count; i++) {
                if (emitter.isDisposed()) {
                    return;
                }
                int value = start + i;
                if (doError && i == 2) {
                    throw new RuntimeException("ошибка на элементе #" + (i + 1) + " (value=" + value + ")");
                }
                emitter.onNext(value);
                if (delay > 0) {
                    Thread.sleep(delay);
                }
            }
            emitter.onComplete();
        });

        if (doMap) {
            o = o.map(x -> x * factor);
        }
        if (doFilter) {
            o = o.filter(x -> Math.floorMod(x, mod) == 0);
        }
        if (doFlatMap) {
            o = o.flatMap(x -> Observable.range(x, k));
        }

        if (subOn != null) {
            o = o.subscribeOn(subOn);
        }
        if (obsOn != null) {
            o = o.observeOn(obsOn);
        }

        final Observable<Integer> pipeline = o;

        Thread runner = new Thread(() -> {
            Disposable d = pipeline.subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    if (myRun == runId.get()) {
                        emit("NEXT", String.valueOf(item));
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (myRun == runId.get()) {
                        emit("ERROR", t.getMessage());
                        status = "ERROR";
                    }
                }

                @Override
                public void onComplete() {
                    if (myRun == runId.get()) {
                        emit("COMPLETE", "");
                        status = "COMPLETED";
                    }
                }
            });
            subscription = d;
        }, "rx-run-" + myRun);
        runner.setDaemon(true);
        runner.start();
    }

    private void emit(String type, String value) {
        rowBuffer.add(new Object[]{type, value, Thread.currentThread().getName()});
    }

    private Scheduler scheduler(String name) {
        return switch (name) {
            case "io" -> Schedulers.io();
            case "computation" -> Schedulers.computation();
            case "single" -> Schedulers.single();
            default -> null;
        };
    }

    private void refresh() {
        Object[] r;
        boolean changed = false;
        while ((r = rowBuffer.poll()) != null) {
            String type = (String) r[0];
            String value = (String) r[1];
            String thread = (String) r[2];
            if (!threadCounts.containsKey(thread)) {
                threadsModel.addElement(thread);
            }
            threadColors.computeIfAbsent(thread,
                    t -> PALETTE[threadColors.size() % PALETTE.length]);
            threadCounts.merge(thread, 1, Integer::sum);
            if ("NEXT".equals(type)) {
                nextCount++;
            }
            tableModel.addRow(new Object[]{nextSeq.incrementAndGet(),
                    LocalTime.now().format(TS), type, value, thread});
            changed = true;
        }
        if (changed) {
            table.scrollRectToVisible(table.getCellRect(table.getRowCount() - 1, 0, true));
        }
        if (changed) {
            threadsList.repaint();
        }
        statusLbl.setText(status);
        statusLbl.setForeground(statusColor(status));
        countsLbl.setText("NEXT: " + nextCount);
        disposeBtn.setEnabled(subscription != null && "RUNNING".equals(status));
    }

    private static Color statusColor(String s) {
        return switch (s) {
            case "RUNNING" -> new Color(0x1A5FB4);
            case "COMPLETED" -> new Color(0x1B7F2E);
            case "ERROR" -> new Color(0xC62828);
            case "DISPOSED" -> new Color(0xB8860B);
            default -> Color.GRAY;
        };
    }

    private final class EventRenderer extends DefaultTableCellRenderer {
        @Override
        public Component getTableCellRendererComponent(JTable t, Object value, boolean sel,
                                                       boolean focus, int row, int col) {
            Component c = super.getTableCellRendererComponent(t, value, sel, focus, row, col);
            String type = String.valueOf(tableModel.getValueAt(row, 2));
            c.setForeground(Color.BLACK);
            if (col == 2) {
                c.setForeground(switch (type) {
                    case "ERROR" -> new Color(0xC62828);
                    case "COMPLETE" -> new Color(0x1B7F2E);
                    default -> new Color(0x333333);
                });
            } else if (col == 4) {
                Color tc = threadColors.get(String.valueOf(value));
                if (tc != null) {
                    c.setForeground(tc);
                }
            }
            return c;
        }
    }

    private final class ThreadCellRenderer extends DefaultListCellRenderer {
        @Override
        public Component getListCellRendererComponent(JList<?> list, Object value, int index,
                                                      boolean sel, boolean focus) {
            super.getListCellRendererComponent(list, value, index, sel, focus);
            String name = String.valueOf(value);
            Integer cnt = threadCounts.get(name);
            setText(name + "  (" + (cnt == null ? 0 : cnt) + ")");
            if (!sel) {
                Color col = threadColors.get(name);
                if (col != null) {
                    setForeground(col);
                }
            }
            return this;
        }
    }

    private static final String TIP_SOURCE = html(
            "<b>Источник</b> — Observable.create, который эмитит count целых чисел, "
            + "начиная со start, проверяя отмену (isDisposed) перед каждым элементом.");
    private static final String TIP_DELAY = html(
            "<b>Задержка</b> между эмиссиями (Thread.sleep). Нужна, чтобы увидеть поток во времени "
            + "и успеть нажать Dispose. При 0 элементы летят мгновенно.");
    private static final String TIP_MAP = html(
            "<b>map</b> — преобразует каждый элемент: x → x × factor.");
    private static final String TIP_FILTER = html(
            "<b>filter</b> — пропускает только элементы, где x % mod == 0 (mod=2 ⇒ только чётные).");
    private static final String TIP_FLATMAP = html(
            "<b>flatMap</b> — каждый элемент x разворачивается в под-поток range(x, k) "
            + "(k чисел: x, x+1, ..., x+k-1), и все под-потоки сливаются в один.");
    private static final String TIP_ERROR = html(
            "Заставляет источник бросить исключение на 3-м элементе — чтобы увидеть, "
            + "как ошибка доходит до onError и поток завершается.");
    private static final String TIP_SUBSCRIBE_ON = html(
            "<b>subscribeOn</b> — на каком планировщике ЗАПУСКАЕТСЯ источник (где «рождаются» данные).<br>"
            + "По умолчанию io, чтобы UI не блокировался и работал Dispose. «—» = на потоке подписки.");
    private static final String TIP_OBSERVE_ON = html(
            "<b>observeOn</b> — на каком планировщике ДОСТАВЛЯЮТСЯ события наблюдателю "
            + "(где выполняется onNext/onError/onComplete). Посмотрите, как меняется колонка «поток».");

    private static JComponent labelWithInfo(String text, String tip) {
        JPanel r = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 0));
        r.setOpaque(false);
        JLabel l = new JLabel(text);
        l.setToolTipText(tip);
        r.add(l);
        r.add(infoButton(tip));
        return r;
    }

    private static JButton infoButton(String tip) {
        JButton b = new JButton("i");
        b.setMargin(new Insets(0, 0, 0, 0));
        b.setPreferredSize(new Dimension(18, 18));
        b.setFont(b.getFont().deriveFont(Font.BOLD, 11f));
        b.setForeground(new Color(0x1A5FB4));
        b.setFocusable(false);
        b.setToolTipText(tip);
        b.addActionListener(e -> JOptionPane.showMessageDialog(
                b, tip, "Описание", JOptionPane.INFORMATION_MESSAGE));
        return b;
    }

    private static JComponent row(Component... comps) {
        JPanel p = new JPanel(new FlowLayout(FlowLayout.LEFT, 4, 2));
        for (Component c : comps) {
            p.add(c);
        }
        return p;
    }

    private static JComponent rowLeft(Component... comps) {
        return row(comps);
    }

    private static String html(String body) {
        return "<html><div style='width:320px'>" + body + "</div></html>";
    }

    private static JSpinner intSpinner(int value, int min, int max) {
        JSpinner s = new JSpinner(new SpinnerNumberModel(value, min, max, 1));
        s.setPreferredSize(new Dimension(64, 24));
        return s;
    }

    private static int intVal(JSpinner s) {
        return ((Number) s.getValue()).intValue();
    }

    private static JLabel bold(JLabel l) {
        l.setFont(l.getFont().deriveFont(Font.BOLD));
        return l;
    }

    private static <T extends JComponent> T titled(T c, String title) {
        c.setBorder(new TitledBorder(title));
        return c;
    }

    private static void cap(JComponent c) {
        c.setAlignmentX(Component.LEFT_ALIGNMENT);
        c.setMaximumSize(new Dimension(Integer.MAX_VALUE, c.getPreferredSize().height));
    }
}
