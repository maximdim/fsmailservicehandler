/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.handler.dataimport;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileFilter;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import javax.mail.Address;
import javax.mail.Flags;
import javax.mail.Message;
import javax.mail.MessagingException;
import javax.mail.Multipart;
import javax.mail.Part;
import javax.mail.Session;
import javax.mail.internet.AddressException;
import javax.mail.internet.ContentType;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import javax.mail.internet.MimeUtility;
import javax.mail.util.SharedFileInputStream;

import org.apache.commons.codec.digest.DigestUtils;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.nodes.Node;
import org.jsoup.nodes.TextNode;
import org.jsoup.select.NodeTraversor;
import org.jsoup.select.NodeVisitor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An {@link EntityProcessor} instance which can index emails along with their attachments 
 * from mail messages stored in local FS.
 * 
 * This code borrows many parts from existing Solr's {@link MailEntityProcessor}. Too bad
 * MailEntityProcessor is not written with extension in mind - otherwise only authentication
 * mechanism and multi-user support could be added
 * 
 * @author Dmitri Maximovich maxim@maximdim.com
 *
 */
public class FsMailEntityProcessor extends EntityProcessorBase {
  static final Logger LOG = LoggerFactory.getLogger(FsMailEntityProcessor.class);

  // Fields To Index
  // single valued
  private static final String USER_ID = "userId";
  private static final String MESSAGE_ID = "messageId";
  private static final String SUBJECT = "subject";
  private static final String FROM = "from";
  private static final String FROM_CLEAN = "from_clean";
  private static final String SENT_DATE = "sentDate";
  private static final String RECEIVED_DATE = "receivedDate";
  private static final String XMAILER = "xMailer";
  // first 'To' address - need it for sorting. Sort is impossible for multivalued fields
  private static final String TO = "to";
  private static final String TO_CLEAN = "to_clean";
  // hash of the important fields
  private static final String HASH = "hash";
  // multi valued
  private static final String TO_CC_BCC = "allTo";
  private static final String TO_CC_BCC_CLEAN = "allTo_clean";
  private static final String FLAGS = "flags";
  private static final String CONTENT = "content";
  // No "attachment" field any more: attachments are never opened, see addContentFromPart. The
  // schema's field of that name was never indexed or stored, so nothing read what went into it.
  private static final String ATTACHMENT_NAMES = "attachmentNames";
  // flag values
  private static final String FLAG_ANSWERED = "answered";
  private static final String FLAG_DELETED = "deleted";
  private static final String FLAG_DRAFT = "draft";
  private static final String FLAG_FLAGGED = "flagged";
  private static final String FLAG_RECENT = "recent";
  private static final String FLAG_SEEN = "seen";

  private final Session session = Session.getDefaultInstance(new Properties(), null);

  private File dataDir;
  // never null - init() replaces it, but the part handling must not NPE before that
  private List<String> ignoreFrom = Collections.emptyList();

  private Iterator<String> fileNames;

  @Override
  public void init(Context context) {
    super.init(context);

    // see https://javaee.github.io/javamail/FAQ#castmultipart
    Thread.currentThread().setContextClassLoader(this.getClass().getClassLoader());

    // Validate up front. An unreadable dataDir makes listFiles() return null, and the walk then
    // quietly yields nothing - the import would report success having indexed zero documents.
    String dataDirName = getStringFromContext("dataDir", null);
    if (dataDirName == null) {
      throw new DataImportHandlerException(DataImportHandlerException.SEVERE,
          "'dataDir' attribute is required");
    }
    this.dataDir = new File(dataDirName);
    if (!this.dataDir.isDirectory()) {
      throw new DataImportHandlerException(DataImportHandlerException.SEVERE,
          "dataDir ["+this.dataDir.getAbsolutePath()+"] is not an existing directory");
    }
    this.ignoreFrom = Arrays.asList(getStringFromContext("ignoreFrom", "qwe123").split(","));
    this.sinceRewindMinutes = parseRewindMinutes(getStringFromContext("sinceRewindMinutes", null));

    LOG.info("datadir: "+this.dataDir);
    LOG.info("ignoreFrom: "+this.ignoreFrom);
    LOG.info("sinceRewindMinutes: "+this.sinceRewindMinutes);

    // We don't distinguish between full and delta import here. Always need to be triggered
    // as FULL dump but we would look at date from 'dataimport.properties' to determine last index time
    // and only process delta changes
    LOG.info("Current process: "+context.currentProcess());
    Date since = getSince(context);
    LOG.info("Using since: "+since);
    
    List<String> files = new ArrayList<String>();
    getFolderFiles(dataDir, since, files);
    LOG.info("Files to process: "+files.size());

    this.fileNames = files.iterator();
  }

  // How far back before the recorded last index time the import reaches. Overridable with the
  // 'sinceRewindMinutes' entity attribute.
  //
  // last_index_time is stamped with the moment the import *started*, and run.sh writes every file
  // before it fires the import, so in the normal case nothing would be missed with no rewind at
  // all. The margin covers the abnormal case: a file written while a walk is already in progress,
  // or a clock that stepped. Ten minutes is two 5 minute backup runs.
  //
  // It is not free - every run re-indexes whatever was written inside the window. Measured on
  // mjb1, 60 minutes meant ~48 documents a run against ~4 genuinely new ones.
  static final int DEFAULT_SINCE_REWIND_MINUTES = 10;

  private int sinceRewindMinutes = DEFAULT_SINCE_REWIND_MINUTES;

  private Date getSince(Context c) {
    // perhaps there is a better way to get last index time?
    return parseSince(c.replaceTokens("${dataimporter.last_index_time}"), this.sinceRewindMinutes);
  }

  /**
   * @return the cutoff {@link #shouldAcceptFile} selects on, or null to accept every file
   */
  static Date parseSince(String sinceStr, int rewindMinutes) {
    // if there are no last delta time (e.g. file removed) date in 1969 is returned
    if (sinceStr == null || sinceStr.contains("1969")) {
      return null;
    }
    SimpleDateFormat df = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
    try {
      Date date = df.parse(sinceStr);
      Calendar cal = Calendar.getInstance();
      cal.setTime(date);
      cal.add(Calendar.MINUTE, -rewindMinutes);
      LOG.info("Since date " + date + "->" + cal.getTime() + " (rewind " + rewindMinutes + "m)");
      return cal.getTime();
    }
    catch (ParseException e) {
      LOG.error("Failed to parse date: ["+sinceStr+"]");
      return null;
    }
  }

  /**
   * A bad value here is silently destructive: a negative rewind moves the cutoff *forward*, so
   * files that were never indexed are skipped and the import still reports success. Fail the
   * import instead of quietly losing mail.
   */
  static int parseRewindMinutes(String raw) {
    if (raw == null || raw.trim().isEmpty()) {
      return DEFAULT_SINCE_REWIND_MINUTES;
    }
    int minutes;
    try {
      minutes = Integer.parseInt(raw.trim());
    }
    catch (NumberFormatException e) {
      throw new DataImportHandlerException(DataImportHandlerException.SEVERE,
          "'sinceRewindMinutes' is not a number: ["+raw+"]");
    }
    if (minutes < 0) {
      throw new DataImportHandlerException(DataImportHandlerException.SEVERE,
          "'sinceRewindMinutes' must not be negative: "+minutes);
    }
    return minutes;
  }
  
  @Override
  public Map<String, Object> nextRow() {
    while(this.fileNames.hasNext()) {
      File file = new File(this.fileNames.next());
      //LOG.info("Processing "+file.getAbsolutePath());
      FileInfo fi = null;
      try {
        fi = new FileInfo(file);
      } 
      catch (InvalidFileException e) {
        LOG.error("We should be able to parse this FileInfo here: "+e.getMessage()+": "+file.getName());
        continue;
      }
      
      Map<String, Object> row = readDocument(file);
      if (row == null) {
        continue;
      }
      // use file name as id - it's guaranteed to be unique
      row.put(MESSAGE_ID, fi.id);
      row.put(USER_ID, fi.user);
      LOG.info("Processed "+file.getAbsolutePath());
      return row;
    }
    return null;
  }

  /**
   * Indexes one mail file, or returns null if it can't be read or its sender is ignored.
   *
   * The message is read from disk rather than held in memory. Given any stream that is not a
   * SharedInputStream, JavaMail copies the whole message into a byte array, attachments included,
   * although they are never opened: about 90MB allocated for a 16.5MB .mail.gz. On 2026-12-22 two
   * such messages, sent to the whole company and so stored once per mailbox, filled the old
   * generation of the JVM blp2 shares and stopped it for 2 seconds.
   */
  Map<String, Object> readDocument(File f) {
    File unzipped = null;
    try {
      File source = f;
      if (f.getName().toLowerCase().endsWith(".gz")) {
        // Files, not File.createTempFile: this holds someone's mail, and only Files makes it
        // readable by its owner alone
        unzipped = Files.createTempFile("fsmail", ".mail").toFile();
        try (GZIPInputStream is = new GZIPInputStream(new FileInputStream(f))) {
          Files.copy(is, unzipped.toPath(), StandardCopyOption.REPLACE_EXISTING);
        }
        source = unzipped;
      }
      // parts are read lazily from the file, so it has to stay open until the row is built
      try (SharedFileInputStream is = new SharedFileInputStream(source)) {
        return getDocumentFromMail(new MimeMessage(session, is));
      }
    }
    catch (Exception e) {
      LOG.error("Error indexing message from "+f.getAbsolutePath()+": "+e.getMessage(), e);
      return null;
    }
    finally {
      if (unzipped != null && !unzipped.delete()) {
        LOG.warn("Unable to delete temporary file "+unzipped);
      }
    }
  }

  private Map<String, Object> getDocumentFromMail(Message mail) {
    Map<String, Object> row = new HashMap<String, Object>();
    try {
      if(addPartToDocument(mail, row, true)) {
        return row;
      }
      return null;
    } catch (Exception e) {
      LOG.error(e.getMessage(), e);
      return null;
    }
  }

  public boolean addPartToDocument(Part part, Map<String, Object> row, boolean outerMost) throws Exception {
    if (outerMost && part instanceof Message) {
      if (!addEnvelopToDocument(part, row)) {
        return false;
      }
      // store hash - used to filter out non-unique messages on retrieval
      row.put(HASH, DigestUtils.md5Hex(row.get(FROM_CLEAN) + "|" + row.get(TO_CLEAN) +"|"+ row.get(SENT_DATE) + "|" + row.get(SUBJECT)));
    }

    ContentType ctype = contentType(part);
    if (part.isMimeType("multipart/*")) {
      //LOG.info("MimeType: "+ct + ": " + part.getContent().getClass().getName());
      Multipart mp = (Multipart) part.getContent();
      int count = mp.getCount();
      if (part.isMimeType("multipart/alternative")) {
        count = 1;
      }
      for (int i = 0; i < count; i++) {
        addPartQuietly(mp.getBodyPart(i), row);
      }
    }
    else if (part.isMimeType("message/rfc822")) {
      addPartQuietly((Part) part.getContent(), row);
    }
    else {
      addContentFromPart(part, ctype, row);
    }
    return true;
  }

  /**
   * Indexes a nested part, absorbing anything it throws. One part we can't read - a detached
   * pkcs7 signature the parser refused, an encrypted attachment, a malformed Content-Type - used to
   * abort the whole message, so a signed mail was dropped entirely rather than losing just its
   * signature. Whatever else the message carries is still worth indexing.
   */
  private void addPartQuietly(Part part, Map<String, Object> row) {
    try {
      addPartToDocument(part, row, false);
    }
    catch (Exception e) {
      LOG.warn("Skipping unreadable message part ["+describePart(part)+"]: "+e.getMessage());
    }
  }

  // A part's text is cut at this many characters. Tika.parseToString() capped it there, so the
  // stored content field stays the size it was.
  static final int MAX_TEXT_CHARS = 100 * 1000;
  // At most this much of a part is read to get that text. An HTML body can carry megabytes of
  // inline base64 images around a few lines of writing.
  static final int MAX_PART_BYTES = 4 * 1024 * 1024;

  /**
   * Indexes a leaf part. Attachments are recorded by name and never opened. Of the rest, HTML is
   * reduced to its text and every other text type is read as plain text, as Tika's text parser
   * did: calendar invites, returned headers and delivery reports were searchable that way and
   * still are. XML is read as characters and never parsed, so no entity can resolve.
   *
   * Every part used to go through Tika 1.5's auto-detecting parser - PDF, Office, archives, XML,
   * images, audio - inside the JVM that also serves blp2, on mail anyone can send. That Tika has
   * XXE and decompression-bomb CVEs, and what it made of attachments went into a field the schema
   * neither indexes nor stores. In 6,000 messages from November 2026, about 1,900 attachments
   * were parsed for nothing, while the searchable body came from 5,451 text/plain and 563
   * text/html parts. Non-text inline parts (1,138 images and one PDF) gave it nothing.
   */
  private void addContentFromPart(Part part, ContentType ctype, Map<String, Object> row) {
    try {
      if (isSignature(ctype)) {
        // a detached S/MIME signature (smime.p7s): Tika used to refuse it, so its name was never
        // listed, and listing it now would add noise to every signed mail in blp2's mail view
        return;
      }
      String disp = disposition(part);
      if (disp != null && disp.equalsIgnoreCase(Part.ATTACHMENT)) {
        String fileName = fileName(part);
        if (fileName != null) {
          addToList(row, ATTACHMENT_NAMES, fileName);
        }
        return;
      }
      boolean html = ctype.match("text/html");
      if (!"text".equalsIgnoreCase(ctype.getPrimaryType()) && !isPlainTextReport(ctype)) {
        return;
      }
      byte[] bytes = readCapped(part.getInputStream(), MAX_PART_BYTES);
      String charset = ctype.getParameter("charset");
      String text = html
          ? htmlToText(bytes, charset)
          : decode(bytes, charset);
      addToList(row, CONTENT, text.length() > MAX_TEXT_CHARS ? text.substring(0, MAX_TEXT_CHARS) : text);
    }
    catch (Exception e) {
      // see addPartQuietly - an unreadable part must not cost us the rest of the message
      LOG.warn("Skipping unreadable message part ["+describePart(part)+"]: "+e.getMessage());
    }
  }

  // JavaMail refuses a whole header over one bad parameter, such as an unquoted file name with a
  // space in it. These three fall back to what can still be read of it.

  private static final Pattern MIME_TYPE = Pattern.compile("[\\w.+-]+/[\\w.+-]+");

  private static ContentType contentType(Part part) throws MessagingException {
    String header = part.getContentType();
    try {
      return new ContentType(header);
    }
    catch (javax.mail.internet.ParseException e) {
      String type = header.split(";", 2)[0].trim().toLowerCase();
      if (type.equals("csv")) { // some billing systems send this for text/csv
        type = "text/csv";
      }
      ContentType result = new ContentType(MIME_TYPE.matcher(type).matches() ? type : "application/octet-stream");
      String charset = looseParameter(header, "charset");
      if (charset != null) {
        result.setParameter("charset", charset);
      }
      return result;
    }
  }

  private static String disposition(Part part) throws MessagingException {
    try {
      return part.getDisposition();
    }
    catch (javax.mail.internet.ParseException e) {
      return part.getHeader("Content-Disposition")[0].split(";", 2)[0].trim();
    }
  }

  private static String fileName(Part part) throws MessagingException {
    String name = null;
    try {
      name = part.getFileName(); // null, not an exception, when only the Content-Type is malformed
    }
    catch (javax.mail.internet.ParseException e) {
      String[] disposition = part.getHeader("Content-Disposition");
      if (disposition != null) {
        name = looseParameter(disposition[0], "filename");
      }
    }
    return name != null ? name : looseParameter(part.getContentType(), "name");
  }

  /** @return the parameter's value up to the next quote or semicolon, or null if there is none */
  private static String looseParameter(String header, String name) {
    Matcher m = Pattern.compile(";\\s*" + name + "\\s*=\\s*(?:\"([^\"]*)|([^\";]*))", Pattern.CASE_INSENSITIVE)
        .matcher(MimeUtility.unfold(header));
    if (!m.find()) {
      return null;
    }
    String value = (m.group(1) != null ? m.group(1) : m.group(2)).trim();
    return value.isEmpty() ? null : value;
  }

  /** Bounce and read-receipt bodies: plain text by format (RFC 3464, RFC 8098), which Tika indexed. */
  private static boolean isPlainTextReport(ContentType ctype) {
    return ctype.match("message/delivery-status") || ctype.match("message/disposition-notification");
  }

  private static boolean isSignature(ContentType ctype) {
    String base = ctype.getBaseType().toLowerCase(Locale.ROOT);
    return base.equals("application/pkcs7-signature") || base.equals("application/x-pkcs7-signature");
  }

  @SuppressWarnings("unchecked")
  private static void addToList(Map<String, Object> row, String field, String value) {
    List<String> values = (List<String>) row.get(field);
    if (values == null) {
      values = new ArrayList<String>();
      row.put(field, values);
    }
    values.add(value);
  }

  static byte[] readCapped(InputStream is, int max) throws IOException {
    try {
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      byte[] buf = new byte[8192];
      int n;
      while (out.size() < max && (n = is.read(buf, 0, Math.min(buf.length, max - out.size()))) > 0) {
        out.write(buf, 0, n);
      }
      return out.toByteArray();
    }
    finally {
      is.close();
    }
  }

  private static final Charset WINDOWS_1252 = Charset.forName("windows-1252");

  /**
   * Decodes a text part with the charset it declares. A part that declares none, names one Java
   * doesn't know, or claims US-ASCII while carrying 8-bit bytes is read as UTF-8 if it is valid
   * UTF-8, and otherwise as windows-1252, the Latin-1 superset that undeclared 8-bit mail
   * nearly always is. A declared ISO-8859-1 is read as windows-1252 too, as browsers do: mail
   * labelled Latin-1 routinely carries Windows' euro sign, quotes and dashes in 0x80-0x9F.
   */
  static String decode(byte[] bytes, String mimeCharset) {
    // JavaMail maps the label "us-ascii" to ISO-8859-1, so test the label, not the Charset
    boolean saysAscii = mimeCharset != null
        && mimeCharset.trim().replace("\"", "").equalsIgnoreCase("us-ascii");
    Charset declared = saysAscii && hasHighBit(bytes) ? null : charsetOf(mimeCharset);
    if (declared != null) {
      return new String(bytes, declared.equals(StandardCharsets.ISO_8859_1) ? WINDOWS_1252 : declared);
    }
    try {
      return StandardCharsets.UTF_8.newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(bytes)).toString();
    }
    catch (CharacterCodingException e) {
      return new String(bytes, WINDOWS_1252);
    }
  }

  private static Charset charsetOf(String mimeCharset) {
    if (mimeCharset == null || mimeCharset.trim().isEmpty()) {
      return null;
    }
    try {
      return Charset.forName(MimeUtility.javaCharset(mimeCharset.trim()));
    }
    catch (IllegalArgumentException e) {   // illegal or unsupported charset name
      return null;
    }
  }

  private static boolean hasHighBit(byte[] bytes) {
    for (byte b : bytes) {
      if (b < 0) {
        return true;
      }
    }
    return false;
  }

  /**
   * The text of an HTML body, each block element on a line of its own. Like Tika's
   * BodyContentHandler, which parseToString used, it takes the body only: no title, script or
   * style.
   */
  static String htmlToText(byte[] bytes, String mimeCharset) {
    Document doc = Jsoup.parse(decode(bytes, mimeCharset));
    doc.select("script, style, noscript, template").remove();
    final StringBuilder sb = new StringBuilder();
    NodeTraversor.traverse(new NodeVisitor() {
      @Override
      public void head(Node node, int depth) {
        if (node instanceof TextNode) {
          sb.append(((TextNode) node).text());
        }
        else if (node instanceof Element && "br".equals(((Element) node).normalName())) {
          sb.append('\n');
        }
        else if (node instanceof Element && ((Element) node).isBlock()) {
          newLine();   // a block starts on a line of its own, as well as ending one
        }
      }

      @Override
      public void tail(Node node, int depth) {
        if (node instanceof Element && ((Element) node).isBlock()) {
          newLine();
        }
      }

      private void newLine() {
        if (sb.length() > 0 && sb.charAt(sb.length() - 1) != '\n') {
          sb.append('\n');
        }
      }
    }, doc.body());
    StringBuilder out = new StringBuilder();
    int blank = 0;
    for (String line : sb.toString().split("\n")) {
      line = line.trim();
      if (line.isEmpty()) {
        blank++;
        continue;
      }
      if (out.length() > 0) {
        out.append(blank > 0 ? "\n\n" : "\n");
      }
      out.append(line);
      blank = 0;
    }
    return out.toString();
  }

  /** Best effort description of a part for logging - the getters throw too. */
  private static String describePart(Part part) {
    try {
      return part.getContentType() + (part.getFileName() != null ? ": "+part.getFileName() : "");
    }
    catch (Exception e) {
      return "unknown part";
    }
  }

  private boolean addEnvelopToDocument(Part part, Map<String, Object> row) throws MessagingException {
    MimeMessage mail = (MimeMessage) part;
    Address[] adresses;
    if ((adresses = mail.getFrom()) != null && adresses.length > 0) {
      String from = adresses[0].toString();
      // check if we should ignore this sender
      for(String ignore: this.ignoreFrom) {
        if (from.toLowerCase().contains(ignore)) {
          LOG.info("Ignoring email from "+from);
          return false;
        }
      }
      row.put(FROM, from);
      row.put(FROM_CLEAN, cleanAddress(from));
    }
    else {
      return false;
    }

    List<String> to = new ArrayList<String>();
    if ((adresses = mail.getRecipients(Message.RecipientType.TO)) != null) {
      addAddressToList(adresses, to);
    }
    if ((adresses = mail.getRecipients(Message.RecipientType.CC)) != null) {
      addAddressToList(adresses, to);
    }
    if ((adresses = mail.getRecipients(Message.RecipientType.BCC)) != null) {
      addAddressToList(adresses, to);
    }
    if (!to.isEmpty()) {
      row.put(TO_CC_BCC, to);
      List<String> cleanAddresses = cleanAddresses(to);
      row.put(TO_CC_BCC_CLEAN, cleanAddresses);
      // save first TO address into separate field
      row.put(TO, to.get(0));
      if (!cleanAddresses.isEmpty()) {
        row.put(TO_CLEAN, cleanAddresses.get(0));
      }
    }

    row.put(MESSAGE_ID, mail.getMessageID());
    row.put(SUBJECT, mail.getSubject());

    {
      Date d = mail.getSentDate();
      if (d != null) {
        row.put(SENT_DATE, d);
      }
    }
    {
      Date d = mail.getReceivedDate();
      if (d != null) {
        row.put(RECEIVED_DATE, d);
      }
    }

    List<String> flags = new ArrayList<String>();
    for (Flags.Flag flag : mail.getFlags().getSystemFlags()) {
      if (flag == Flags.Flag.ANSWERED) {
        flags.add(FLAG_ANSWERED);
      } else if (flag == Flags.Flag.DELETED) {
        flags.add(FLAG_DELETED);
      } else if (flag == Flags.Flag.DRAFT) {
        flags.add(FLAG_DRAFT);
      } else if (flag == Flags.Flag.FLAGGED) {
        flags.add(FLAG_FLAGGED);
      } else if (flag == Flags.Flag.RECENT) {
        flags.add(FLAG_RECENT);
      } else if (flag == Flags.Flag.SEEN) {
        flags.add(FLAG_SEEN);
      }
    }
    flags.addAll(Arrays.asList(mail.getFlags().getUserFlags()));
    row.put(FLAGS, flags);

    String[] hdrs = mail.getHeader("X-Mailer");
    if (hdrs != null) {
      row.put(XMAILER, hdrs[0]);
    }
    return true;
  }

  private void addAddressToList(Address[] adresses, List<String> to) throws AddressException {
    for (Address address : adresses) {
      to.add(address.toString());
      InternetAddress ia = (InternetAddress) address;
      if (ia.isGroup()) {
        InternetAddress[] group = ia.getGroup(false);
        for (InternetAddress member : group) {
          to.add(member.toString());
        }
      }
    }
  }

  // everything RFC 5322 allows unquoted before the '@', apart from the dot: o'brien, a=b, a/b
  private static final String LOCAL_CHARS = "[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]+";

  private static final String EMAIL_PATTERN =
      "^" + LOCAL_CHARS + "(\\." + LOCAL_CHARS + ")*@"
      + "[A-Za-z0-9-]+(\\.[A-Za-z0-9-]+)*(\\.[A-Za-z]{2,})$";
  
  private static final Pattern emailPattern = Pattern.compile(EMAIL_PATTERN);
  
  /**
   * @return 'clean' email address or null if it doesn't look like email address
   */
  private static String cleanAddress(String a) {
    if (a == null || a.trim().isEmpty()) {
      return null;
    }
    int i = a.indexOf('<');
    int j = a.indexOf('>', i);
    if (i >= 0 && j > i) {
      String mail = a.substring(i+1, j);
      if (emailPattern.matcher(mail).matches()) {
        return mail.toLowerCase();
      }
    }
    else {
      return a.trim().toLowerCase();
    }
    return null;
  }
  
  private static List<String> cleanAddresses(List<String> aa) {
    List<String> result = new ArrayList<String>();
    for(String a: aa) {
      String email = cleanAddress(a);
      if (email != null) {
        result.add(email);
      }
    }
    return result;
  }

  private String getStringFromContext(String prop, String ifNull) {
    String v = ifNull;
    String val = context.getEntityAttribute(prop);
    if (val != null) {
      val = context.replaceTokens(val);
      v = val;
    }
    return v;
  }
  
  void getFolderFiles(File dir, final Date since, final List<String> fileNames) {
    // Fetch an list of file objects that pass the filter, however the
    // returned array is never populated; accept() always returns false.
    // Rather we make use of the fileNames list which is populated as
    // a side affect of the accept method.
    //
    // Directories used to be pruned here by the yyyy/MM/dd in their path. That was wrong for the
    // same reason the file name date was wrong (see shouldAcceptFile) - a message backfilled today
    // lands in an old day folder, so pruning threw it away before any file inside was looked at.
    // Walking everything costs ~1s for 133K files, which is affordable once per import run.
    dir.listFiles(new FileFilter() {
      @Override
      public boolean accept(File f) {
        if (f.isDirectory()) {
          getFolderFiles(f, since, fileNames);
        }
        else {
          if (shouldAcceptFile(f, since)) {
            fileNames.add(f.getAbsolutePath());
          }
        }
        return false;
      }
    });
  }

  boolean shouldAcceptFile(File f, Date since) {
    if (f.isDirectory()) {
      return false;
    }
    String name = f.getName();
    if (!(name.endsWith(".mail") || name.endsWith(".mail.gz"))) {
      return false;
    }
    // Select on the file modification time rather than on the date in the file name. The name
    // carries the date the message was *received*, so mail backfilled from an old date looks
    // stale and would never be picked up, no matter when the file was actually written.
    if (since != null && f.lastModified() <= since.getTime()) {
      return false;
    }

    try {
      // reject now what nextRow() wouldn't be able to parse later
      new FileInfo(f);
      return true;
    }
    catch (InvalidFileException e) {
      LOG.error(e.getMessage(), e);
      return false;
    }
  }
  
  static class FileInfo {
    // gmailbackup creates files with following format: "user_yyyyMMdd'T'HHmmss_hash.mail"
    private static final String DATE_PATTERN = "yyyyMMdd'T'HHmmss";
    final String id;
    final String user;

    FileInfo(File f) throws InvalidFileException {
      String name = f.getName();
      if (!(name.endsWith(".mail") || name.endsWith(".mail.gz"))) {
        throw new InvalidFileException("File name not recognized ["+name+"]");
      }
      // remove extension
      name = name.substring(0, name.lastIndexOf('.'));
      this.id = name;
      // split by user, date and hash
      String[] parts = name.split("_");
      if (parts.length != 3) {
        throw new InvalidFileException("Not parseable file name ["+name+"]");
      }
      this.user = parts[0];
      try {
        // The parsed value is unused - files are selected by modification time now - but a name
        // whose date we can't read is a name we don't understand, so reject it here rather than
        // letting nextRow() choke on it. SimpleDateFormat is not thread safe, so build one per
        // parse instead of sharing a static instance.
        new SimpleDateFormat(DATE_PATTERN, Locale.US).parse(parts[1]);
      }
      catch (ParseException e) {
        throw new InvalidFileException("Unable to parse date from file ["+name+"]");
      }
    }
  }
  
  static class InvalidFileException extends Exception {
    InvalidFileException(String message) {
      super(message);
    }

    private static final long serialVersionUID = 1L;
  }
  
}
